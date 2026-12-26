//! A pipeline's plugin table backend, as its tables and the checkpoint
//! coordinator share it.

use super::apply::retry;
use super::plugin::PluginTables;
use crate::error::Result;
use crate::streamling_err;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use streamling_plugin::api::table::TableBackend;
use tokio::sync::watch;

pub struct TableCheckpoints {
    backend: PluginTables,
    tables: Mutex<HashSet<String>>,
    /// The last committed epoch, or why checkpoints failed.
    state: watch::Sender<std::result::Result<u64, String>>,
}

impl TableCheckpoints {
    /// Takes ownership of the pipeline's stored tables, waiting while another
    /// process has it.
    pub async fn open(backend: PluginTables) -> Result<Arc<Self>> {
        let epoch = retry(backend.name(), "open", || backend.open()).await?;
        Ok(Arc::new(Self {
            backend,
            tables: Mutex::default(),
            state: watch::channel(Ok(epoch)).0,
        }))
    }

    /// The storage of `table`. Call it once per table.
    pub async fn table(&self, table: &str) -> Result<Arc<dyn TableBackend>> {
        let backend = retry(table, "open", || self.backend.table(table)).await?;
        self.tables.lock().insert(table.to_string());
        Ok(backend)
    }

    /// The last committed epoch. Fails once a checkpoint failed.
    pub fn epoch(&self) -> Result<u64> {
        self.state
            .borrow()
            .clone()
            .map_err(|error| streamling_err!("{}", error))
    }

    /// Commits `epoch`, which every sink of `live` acknowledged. Returns false
    /// if a later epoch covers it.
    pub(crate) async fn commit(&self, epoch: u64, live: &HashSet<String>) -> Result<bool> {
        if epoch <= self.epoch()? {
            return Ok(true);
        }
        let live = self.tables.lock().intersection(live).cloned().collect();
        let committed = self.backend.commit(epoch, live).await?;
        if committed {
            self.state.send_if_modified(|state| match state {
                Ok(last) => {
                    *last = epoch;
                    true
                }
                Err(_) => false,
            });
        }
        Ok(committed)
    }

    pub(crate) fn checkpoint_wanted(&self) -> BoxFuture<'static, Result<()>> {
        self.backend.checkpoint_wanted()
    }

    /// Fails the pipeline, even while its sources are idle. The first failure
    /// is kept.
    pub fn fail(&self, error: String) {
        self.state.send_if_modified(|state| {
            let first = state.is_ok();
            if first {
                *state = Err(error);
            }
            first
        });
    }

    /// Resolves with the reason once a checkpoint failed.
    pub async fn failure(&self) -> String {
        let mut state = self.state.subscribe();
        loop {
            if let Err(error) = &*state.borrow_and_update() {
                return error.clone();
            }
            if state.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

impl fmt::Debug for TableCheckpoints {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("TableCheckpoints")
            .field("backend", &self.backend.name())
            .field("state", &*self.state.borrow())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::test_plugins::plugin_tables;
    use streamling_plugin::table_store::testing::{FAIL_OPEN, LOCKED_OPENS};

    #[tokio::test]
    async fn opening_waits_for_the_process_that_has_the_tables() {
        let tables = plugin_tables("locked", &[(LOCKED_OPENS, "2")]);
        let tables = TableCheckpoints::open(tables).await.unwrap();
        assert_eq!(tables.epoch().unwrap(), 0);

        let tables = plugin_tables("locked", &[(FAIL_OPEN, "fatal")]);
        assert!(TableCheckpoints::open(tables).await.is_err());
    }
}
