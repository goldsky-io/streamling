//! Hold faster partitions at each marker until every live partition has
//! applied its prefix. Never hold a table write lock while waiting for a peer.
use super::postgres::PipelineRecovery;
use crate::checkpoints::checkpoint_management::DEFAULT_CHECKPOINT_TIMEOUT_SEC;
use anyhow::{Context, Result, ensure};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::{Mutex, watch};

pub(in crate::table) struct TableBarrier {
    recovery: Weak<PipelineRecovery>,
    // None means clean EOF. An ended partition covers every later marker.
    positions: Mutex<Vec<Option<u64>>>,
    prepared: watch::Sender<u64>,
}

impl TableBarrier {
    pub(in crate::table) fn new(recovery: &Arc<PipelineRecovery>) -> Self {
        Self {
            recovery: Arc::downgrade(recovery),
            positions: Mutex::default(),
            prepared: watch::channel(0).0,
        }
    }

    pub(in crate::table) async fn arrive(
        &self,
        table: &str,
        partition: usize,
        width: usize,
        epoch: Option<u64>,
    ) -> Result<()> {
        let recovery = self.recovery.upgrade().context("checkpoint store closed")?;
        let mut prepared = self.prepared.subscribe();
        let mut positions = self.positions.lock().await;
        if positions.is_empty() {
            positions.resize(width, Some(0));
        }
        ensure!(
            positions.len() == width && partition < width,
            "partition layout changed"
        );
        let previous = positions[partition].context("marker after EOF")?;
        positions[partition] = epoch.map(|e| e.max(previous));
        if let Some(aligned) = positions.iter().flatten().min().copied()
            && aligned > *prepared.borrow()
        {
            recovery.prepare(table, aligned).await?;
            self.prepared.send_replace(aligned);
        }
        drop(positions);
        if let Some(epoch) = epoch
            && *prepared.borrow() < epoch
        {
            tokio::select! {
                result = tokio::time::timeout(Duration::from_secs(DEFAULT_CHECKPOINT_TIMEOUT_SEC),
                    prepared.wait_for(|e| *e >= epoch)) => {
                    result.context("timed out aligning table partitions")??;
                }
                error = recovery.failure() => anyhow::bail!(error),
            }
        }
        Ok(())
    }
}
