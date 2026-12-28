//! Holds a table's faster partitions at each marker until every live one has
//! applied its rows up to it, then prepares the table's checkpoint. Never waits
//! while holding the table's lock.

use super::TableStore;
use super::checkpoints::TableCheckpoints;
use crate::error::Result;
use crate::streamling_bail;
use std::sync::Arc;
use tokio::sync::{Mutex, watch};
use tracing::warn;

pub(super) struct TableBarrier {
    store: Arc<TableStore>,
    checkpoints: Arc<TableCheckpoints>,
    /// The last marker of each partition. `None` once it ended, which covers
    /// every later marker.
    positions: Mutex<Vec<Option<u64>>>,
    prepared: watch::Sender<u64>,
}

impl TableBarrier {
    pub(super) fn new(store: Arc<TableStore>, checkpoints: Arc<TableCheckpoints>) -> Self {
        Self {
            store,
            checkpoints,
            positions: Mutex::default(),
            prepared: watch::channel(0).0,
        }
    }

    /// `partition` of `width` applied its rows up to the marker of `epoch`, or
    /// ended. Returns once the epoch is prepared.
    pub(super) async fn arrive(
        &self,
        partition: usize,
        width: usize,
        epoch: Option<u64>,
    ) -> Result<()> {
        let mut prepared = self.prepared.subscribe();
        let mut positions = self.positions.lock().await;
        if positions.is_empty() {
            positions.resize(width, Some(0));
        }
        if positions.len() != width || partition >= width {
            streamling_bail!("the partition count changed from {}", positions.len());
        }
        let Some(previous) = positions[partition] else {
            streamling_bail!("partition {} got a marker after it ended", partition);
        };
        positions[partition] = epoch.map(|epoch| epoch.max(previous));
        if let Some(aligned) = positions.iter().flatten().min().copied()
            && aligned > *prepared.borrow()
        {
            let prepare = self.store.prepare(aligned);
            self.checkpoints
                .stage(self.store.name(), aligned, prepare)
                .await?;
            self.prepared.send_replace(aligned);
        }
        drop(positions);
        let Some(epoch) = epoch else {
            return Ok(());
        };
        loop {
            tokio::select! {
                biased;
                _ = prepared.wait_for(|prepared| *prepared >= epoch) => return Ok(()),
                error = self.checkpoints.failure() => streamling_bail!("{}", error),
                () = tokio::time::sleep(self.checkpoints.timeout()) => self.warn(partition, epoch),
            }
        }
    }

    /// Not a failure: a sink that stalls holds back the partitions behind it.
    fn warn(&self, partition: usize, epoch: u64) {
        let table = self.store.name();
        match self.positions.try_lock() {
            Ok(positions) => {
                let behind: Vec<_> = positions
                    .iter()
                    .enumerate()
                    .filter(|(_, reached)| reached.is_some_and(|reached| reached < epoch))
                    .map(|(partition, _)| partition)
                    .collect();
                warn!(
                    "table '{table}': partition {partition} still waits at checkpoint {epoch} \
                     for partitions {behind:?}"
                );
            }
            Err(_) => warn!("table '{table}' is still preparing checkpoint {epoch}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::test_plugins::plugin_tables;
    use crate::table::testing::store_on;
    use crate::table::{JournalTrim, OnSchemaChange, VersionRetention};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::time::Duration;
    use streamling_plugin::table_store::testing::MemoryDatabase;

    const TABLE: &str = "tokens";
    const TIMEOUT: Duration = Duration::from_millis(20);

    async fn barrier(application: &str) -> TableBarrier {
        let tables = plugin_tables(application, &[]);
        let checkpoints = TableCheckpoints::open(tables, TIMEOUT).await.unwrap();
        let store = store_on(
            TABLE,
            &Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("_gs_op", DataType::Utf8, false),
            ])),
            &["id"],
            None,
            VersionRetention::Latest,
            JournalTrim::OnFinalize,
            OnSchemaChange::Fail,
            checkpoints.table(TABLE).await.unwrap(),
        );
        TableBarrier::new(Arc::new(store.unwrap()), checkpoints)
    }

    #[tokio::test]
    async fn every_live_partition_reaches_the_marker_before_the_table_is_prepared() {
        let database = MemoryDatabase::of("aligned");
        let barrier = barrier("aligned").await;
        let mut first = Box::pin(barrier.arrive(0, 3, Some(1)));
        assert!(futures::poll!(&mut first).is_pending());
        let mut second = Box::pin(barrier.arrive(1, 3, Some(1)));
        assert!(futures::poll!(&mut second).is_pending());
        // A sink that stalls another partition can outlast the timeout.
        tokio::time::sleep(TIMEOUT * 3).await;
        assert!(futures::poll!(&mut first).is_pending());
        assert_eq!(database.staged(), None);

        barrier.arrive(2, 3, None).await.unwrap();
        first.await.unwrap();
        second.await.unwrap();
        assert_eq!(database.staged(), Some(1));

        // The slower partition skipped an epoch, which the later one covers.
        let mut first = Box::pin(barrier.arrive(0, 3, Some(3)));
        assert!(futures::poll!(&mut first).is_pending());
        barrier.arrive(1, 3, Some(3)).await.unwrap();
        first.await.unwrap();
        assert_eq!(database.staged(), Some(3));
    }

    #[tokio::test]
    async fn a_failure_elsewhere_releases_a_waiting_partition() {
        let barrier = barrier("released").await;
        let mut waiting = Box::pin(barrier.arrive(0, 2, Some(1)));
        assert!(futures::poll!(&mut waiting).is_pending());
        barrier.checkpoints.fail("the disk is full".to_string());
        let err = waiting.await.unwrap_err().to_string();
        assert!(err.contains("the disk is full"), "{err}");
    }
}
