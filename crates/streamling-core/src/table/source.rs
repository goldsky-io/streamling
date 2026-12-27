//! A source's side of the tables' checkpoints.

use super::checkpoints::TableCheckpoints;
use crate::error::{Result, ResultExt};
use crate::{streamling_bail, streamling_user_bail};
use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use streamling_plugin::SourcePositionsByKey;
use streamling_plugin::api::table::SourcePosition;

/// The keys and values under which the state backend stores a position.
pub type Position = Vec<(String, Value)>;

/// Where a source partition stood at an epoch, `None` if it recorded nothing.
pub(super) type PositionAt = Arc<dyn Fn(u64) -> Result<Option<Position>> + Send + Sync>;

/// One entry of a [`Position`].
pub fn entry(key: impl Into<String>, value: &impl Serialize) -> Result<(String, Value)> {
    let value = serde_json::to_value(value).streamling_context("serializing a source position")?;
    Ok((key.into(), value))
}

/// Through this a source puts its position into every commit of the tables, and
/// learns what the last commit held.
#[derive(Clone)]
pub struct TableSource {
    tables: Arc<TableCheckpoints>,
    name: String,
    /// Its rows reach a table, so it must start where the tables stopped.
    feeds_table: bool,
    /// For the phases of a hybrid source, which has one position of its own: the
    /// phase that runs.
    phase: Option<Arc<Mutex<Option<PositionAt>>>>,
}

impl TableSource {
    pub fn new(tables: Arc<TableCheckpoints>, name: &str, feeds_table: bool) -> Self {
        Self {
            tables,
            name: name.to_string(),
            feeds_table,
            phase: None,
        }
    }

    /// The handle for every phase of this source. They run one after another.
    pub fn of_phases(&self) -> Self {
        Self {
            phase: Some(Arc::default()),
            ..self.clone()
        }
    }

    pub fn checkpoints(&self) -> &Arc<TableCheckpoints> {
        &self.tables
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn restored_positions(&self) -> impl Iterator<Item = &SourcePosition> {
        let positions = self.tables.restored().positions.iter();
        positions.filter(|position| position.source == self.name)
    }

    /// The keys of this source's positions in the commit that the tables start
    /// at. `None` if there are none, and the source starts as without tables.
    pub fn restored_keys(&self) -> Option<HashSet<String>> {
        let keys = self.restored_positions().map(|p| p.key.clone());
        let keys: HashSet<String> = keys.collect();
        (!keys.is_empty()).then_some(keys)
    }

    /// The value that commit holds under `key`.
    pub fn restored<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let position = self.restored_positions().find(|p| p.key == key);
        position
            .map(|position| {
                serde_json::from_slice(&position.position)
                    .streamling_with_context(|| format!("reading position '{key}' of the tables"))
            })
            .transpose()
    }

    /// The keys and values of this source in that commit.
    pub fn restored_by_key(&self) -> Result<SourcePositionsByKey> {
        let keys = self.restored_keys().unwrap_or_default().into_iter();
        keys.filter_map(|key| {
            let value = self.restored(&key).transpose()?;
            Some(value.map(|value| (key, value)))
        })
        .collect()
    }

    /// Lets commits ask for the position of `partition`. Call it before the
    /// partition reads its first row.
    pub fn track(
        &self,
        partition: usize,
        at: impl Fn(u64) -> Result<Option<Position>> + Send + Sync + 'static,
    ) -> Result<()> {
        let at: PositionAt = Arc::new(at);
        if let Some(phase) = &self.phase {
            *phase.lock() = Some(at);
            return Ok(());
        }
        let epoch = self.tables.restored().epoch;
        if epoch > 0 && self.feeds_table && self.restored_keys().is_none() {
            streamling_user_bail!(
                "source '{}' has no position in checkpoint {} of the tables it feeds, so it would \
                 read rows again that they hold, or skip rows that they lack. Use a new \
                 application ID to start over",
                self.name,
                epoch
            );
        }
        let mut sources = self.tables.sources.lock();
        if sources.insert((self.name.clone(), partition), at).is_some() {
            streamling_bail!(
                "two scans read source '{}', which has one position per checkpoint",
                self.name
            );
        }
        Ok(())
    }

    /// Where the running phase stood at `epoch`.
    pub fn phase_at(&self, epoch: u64) -> Result<Option<Position>> {
        let at = self.phase.as_ref().and_then(|phase| phase.lock().clone());
        at.map_or(Ok(None), |at| at(epoch))
    }
}

impl fmt::Debug for TableSource {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("TableSource")
            .field("name", &self.name)
            .field("feeds_table", &self.feeds_table)
            .field("tables", &self.tables)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoints::positions::SourcePositions;
    use crate::plugin::test_plugins::plugin_tables;
    use std::time::Duration;

    async fn open(application_id: &str) -> Arc<TableCheckpoints> {
        let tables = plugin_tables(application_id, &[]);
        TableCheckpoints::open(tables, Duration::from_secs(5))
            .await
            .unwrap()
    }

    /// Tracks a partition that ended at `position`.
    fn track(source: &TableSource, partition: usize, position: u64) -> Result<()> {
        let positions = SourcePositions::default();
        positions.finish(position);
        source.track(partition, move |epoch| {
            let position = positions.at(epoch);
            position
                .map(|position| Ok(vec![entry(format!("offset{partition}"), &position)?]))
                .transpose()
        })
    }

    fn restored(tables: &TableCheckpoints) -> Vec<(&str, &str, &[u8])> {
        let positions = tables.restored().positions.iter();
        positions
            .map(|p| (p.source.as_str(), p.key.as_str(), p.position.as_slice()))
            .collect()
    }

    #[tokio::test]
    async fn a_commit_holds_the_position_of_every_partition() {
        let none = HashSet::new();
        let tables = open("positions").await;
        let a = TableSource::new(tables.clone(), "a", true);
        track(&a, 0, 10).unwrap();
        track(&a, 1, 11).unwrap();
        let idle = SourcePositions::<u64>::default();
        let at = idle.clone();
        TableSource::new(tables.clone(), "b", false)
            .track(0, move |epoch| Ok(at.at(epoch).map(|_| Position::new())))
            .unwrap();
        let error = tables.commit(1, &none).await.unwrap_err().to_string();
        assert!(
            error.contains("source 'b' recorded no position for checkpoint 1"),
            "{error}"
        );
        assert_eq!(tables.epoch().unwrap(), 0);
        idle.finish(0);
        assert!(tables.commit(1, &none).await.unwrap());
        drop(tables);

        let tables = open("positions").await;
        assert_eq!(tables.restored().epoch, 1);
        assert_eq!(
            restored(&tables),
            [("a", "offset0", b"10".as_slice()), ("a", "offset1", b"11")]
        );
        let keys = ["offset0", "offset1"].map(String::from).into();
        assert_eq!(a.restored_keys(), None, "that run started at epoch 0");
        let a = TableSource::new(tables, "a", true);
        assert_eq!(a.restored_keys(), Some(keys));
    }

    #[tokio::test]
    async fn a_source_must_start_where_the_tables_it_feeds_stopped() {
        let none = HashSet::new();
        let tables = open("start").await;
        track(&TableSource::new(tables.clone(), "a", true), 0, 10).unwrap();
        assert!(tables.commit(1, &none).await.unwrap());

        let tables = open("start").await;
        track(&TableSource::new(tables.clone(), "a", true), 0, 10).unwrap();
        // It reaches no table, so the state backend's position will do.
        track(&TableSource::new(tables.clone(), "sinks", false), 0, 0).unwrap();
        let error = track(&TableSource::new(tables, "tables", true), 0, 0).unwrap_err();
        let error = error.to_string();
        assert!(
            error.contains("source 'tables' has no position in checkpoint 1"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_second_scan_of_a_source_fails() {
        let source = TableSource::new(open("two_scans").await, "a", true);
        track(&source, 0, 10).unwrap();
        let error = track(&source, 0, 10).unwrap_err().to_string();
        assert!(error.contains("two scans read source 'a'"), "{error}");
    }

    #[tokio::test]
    async fn the_phases_of_a_source_leave_its_position_to_it() {
        let tables = open("phases").await;
        let phases = TableSource::new(tables.clone(), "a", true).of_phases();
        assert_eq!(phases.phase_at(1).unwrap(), None);
        for position in [10, 20] {
            track(&phases, 0, position).unwrap();
            let entry = entry("offset0", &position).unwrap();
            assert_eq!(phases.phase_at(1).unwrap(), Some(vec![entry]));
        }
        assert!(tables.commit(1, &HashSet::new()).await.unwrap());
        assert!(open("phases").await.restored().positions.is_empty());
    }
}
