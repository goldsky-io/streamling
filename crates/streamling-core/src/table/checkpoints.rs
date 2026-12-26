//! A pipeline's plugin table backend, as its tables and the checkpoint
//! coordinator share it.

use super::apply::retry;
use super::plugin::PluginTables;
use crate::checkpoints::channels::{SubscriberId, next_subscriber_id, subscribed_since};
use crate::checkpoints::checkpoint_management::CHECKPOINT_COORDINATOR_CHANNEL;
use crate::error::Result;
use crate::streamling_err;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use streamling_plugin::api::table::TableBackend;
use tokio::sync::watch;

pub struct TableCheckpoints {
    backend: PluginTables,
    timeout: Duration,
    /// Every table, with the last epoch it staged.
    tables: Mutex<HashMap<String, Option<Stage>>>,
    /// Subscribers from this one on may have missed the last marker.
    late_subscribers: AtomicU64,
    /// The last committed epoch, or why checkpoints failed.
    state: watch::Sender<std::result::Result<u64, String>>,
}

struct Stage {
    epoch: u64,
    /// `None` while it runs.
    done: Option<Instant>,
}

impl TableCheckpoints {
    /// Takes ownership of the pipeline's stored tables, waiting while another
    /// process has it. `timeout` is the coordinator's.
    pub async fn open(backend: PluginTables, timeout: Duration) -> Result<Arc<Self>> {
        let epoch = retry(backend.name(), "open", || backend.open()).await?;
        Ok(Arc::new(Self {
            backend,
            timeout,
            tables: Mutex::default(),
            late_subscribers: AtomicU64::new(SubscriberId::MAX),
            state: watch::channel(Ok(epoch)).0,
        }))
    }

    /// The storage of `table`. Call it once per table.
    pub async fn table(&self, table: &str) -> Result<Arc<dyn TableBackend>> {
        let backend = retry(table, "open", || self.backend.table(table)).await?;
        self.tables.lock().insert(table.to_string(), None);
        Ok(backend)
    }

    pub(super) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Runs `prepare`, which stages `epoch` of `table`. Its failure fails the
    /// pipeline.
    pub(crate) async fn stage(
        &self,
        table: &str,
        epoch: u64,
        prepare: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let record = |done| {
            let stage = Some(Stage { epoch, done });
            self.tables.lock().insert(table.to_string(), stage);
        };
        record(None);
        if let Err(error) = prepare.await {
            self.fail(error.to_string());
            return Err(error);
        }
        record(Some(Instant::now()));
        Ok(())
    }

    /// Call it before sending a marker.
    pub(crate) fn sending_marker(&self) {
        self.late_subscribers
            .store(next_subscriber_id(), Ordering::SeqCst);
    }

    /// The last epoch the `live` tables staged, if its commit is still to
    /// come. The backend has one transaction, so a later stage would rule that
    /// commit out: this epoch must not expire, nor the next marker be sent.
    ///
    /// Unless its marker may be lost: a table didn't stage it, or a source
    /// subscribed only after the marker was sent. Then it is `None` after a
    /// while, which grows with each epoch that went uncommitted so that a
    /// source whose markers are slow, not lost, catches up.
    pub(crate) fn awaiting_commit(&self, live: &HashSet<String>) -> Option<u64> {
        let committed = self.epoch().ok()?;
        let tables = self.tables.lock();
        let stages: Vec<_> = tables
            .iter()
            .filter(|(table, _)| live.contains(*table))
            .map(|(_, stage)| stage.as_ref())
            .collect();
        let epoch = stages.iter().flatten().map(|stage| stage.epoch).max()?;
        let uncommitted = epoch.checked_sub(committed).filter(|epochs| *epochs > 0)?;
        let by_all = stages
            .iter()
            .all(|stage| stage.is_some_and(|stage| stage.epoch == epoch));
        let late_subscribers = self.late_subscribers.load(Ordering::SeqCst);
        if by_all && !subscribed_since(CHECKPOINT_COORDINATOR_CHANNEL, late_subscribers) {
            return Some(epoch);
        }
        let done: Option<Vec<_>> = stages.iter().flatten().map(|stage| stage.done).collect();
        let last_done = done.and_then(|done| done.into_iter().max());
        let patience = self
            .timeout
            .saturating_mul(uncommitted.try_into().unwrap_or(u32::MAX));
        last_done
            .is_none_or(|done| done.elapsed() <= patience)
            .then_some(epoch)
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
        let live = {
            let tables = self.tables.lock();
            let live = tables.keys().filter(|table| live.contains(*table));
            live.cloned().collect()
        };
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
    use futures::FutureExt;
    use streamling_plugin::table_store::testing::{FAIL_OPEN, LOCKED_OPENS};

    const TIMEOUT: Duration = Duration::from_millis(200);

    #[tokio::test]
    async fn opening_waits_for_the_process_that_has_the_tables() {
        let tables = plugin_tables("locked", &[(LOCKED_OPENS, "2")]);
        let tables = TableCheckpoints::open(tables, TIMEOUT).await.unwrap();
        assert_eq!(tables.epoch().unwrap(), 0);

        let tables = plugin_tables("locked", &[(FAIL_OPEN, "fatal")]);
        assert!(TableCheckpoints::open(tables, TIMEOUT).await.is_err());
    }
    #[tokio::test]
    async fn the_wait_for_a_table_that_may_have_missed_the_marker_is_bounded_and_grows() {
        const TIMEOUT: Duration = Duration::from_millis(500);
        let tables = plugin_tables("patience", &[]);
        let tables = TableCheckpoints::open(tables, TIMEOUT).await.unwrap();
        for table in ["a", "b"] {
            tables.table(table).await.unwrap();
        }
        let live = HashSet::from(["a".to_string(), "b".to_string()]);
        let stage = |table, epoch| tables.stage(table, epoch, std::future::ready(Ok(())));
        assert_eq!(tables.awaiting_commit(&live), None);

        let mut running = Box::pin(tables.stage("a", 1, tokio::time::sleep(TIMEOUT * 2).map(Ok)));
        assert!(futures::poll!(&mut running).is_pending());
        tokio::time::sleep(TIMEOUT * 3 / 2).await;
        assert_eq!(tables.awaiting_commit(&live), Some(1), "still preparing");
        running.await.unwrap();
        assert_eq!(tables.awaiting_commit(&live), Some(1));
        tokio::time::sleep(TIMEOUT * 3 / 2).await;
        assert_eq!(tables.awaiting_commit(&live), None);

        stage("a", 2).await.unwrap();
        tokio::time::sleep(TIMEOUT * 3 / 2).await;
        assert_eq!(tables.awaiting_commit(&live), Some(2));
        tokio::time::sleep(TIMEOUT).await;
        assert_eq!(tables.awaiting_commit(&live), None);

        // `b` ended, or caught up.
        let a = HashSet::from(["a".to_string()]);
        assert_eq!(tables.awaiting_commit(&a), Some(2));
        stage("b", 2).await.unwrap();
        tokio::time::sleep(TIMEOUT * 5 / 2).await;
        assert_eq!(tables.awaiting_commit(&live), Some(2));
    }
}
