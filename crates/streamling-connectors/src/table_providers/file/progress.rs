//! Checkpointed progress shared by one scan's partitions.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard};

use datafusion::datasource::listing::PartitionedFile;
use datafusion::error::Result as DataFusionResult;
use serde_derive::{Deserialize, Serialize};
use tracing::{debug, warn};

use streamling_core::checkpoints::checkpoint_management::CheckpointEpoch;
use streamling_core::error::Result;
use streamling_core::table::source::{TableSource, entry};
use streamling_state::{StateKey, StateOperatorBackend};

use super::to_df_err;

/// A file as progress records it. Ordered by `(last_modified_ms, path)`, the
/// order continuous discovery reads files in.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileKey {
    pub last_modified_ms: i64,
    pub path: String,
}

impl From<&PartitionedFile> for FileKey {
    fn from(file: &PartitionedFile) -> Self {
        Self {
            last_modified_ms: file.object_meta.last_modified.timestamp_millis(),
            path: file.object_meta.location.as_ref().to_string(),
        }
    }
}

/// A file that a checkpoint took only the first `rows` rows of. Only sources
/// that feed a table with a backend record these: the tables' checkpoint holds
/// exactly those rows, so a restart must skip them and no others.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PartialFile {
    pub file: FileKey,
    pub rows: u64,
}

/// A read mode's persisted progress, and how the files committed under a
/// finalized checkpoint fold into it.
pub(super) trait Progress: Send + 'static {
    type Persisted: serde::Serialize + serde::de::DeserializeOwned + Debug + Send + Sync + 'static;

    /// The files the persisted progress holds only the first rows of.
    fn partial(&mut self) -> &mut Vec<PartialFile>;

    /// Folds `files` into the progress and returns the value to persist. Must be
    /// idempotent: after a failed `put`, a sibling partition's persist can pass
    /// the same files again before the job tears down.
    fn commit(&mut self, files: Vec<FileKey>) -> Self::Persisted;
}

/// Progress shared by one scan's partitions. The partitions take files from one
/// queue, so each one's emitted files are scattered across the read order; the
/// tracker keeps them per partition, in emission order, and commits the ones
/// each partition emitted before a finalized epoch's marker.
///
/// Persisting an epoch is consistent because a live partition's `Marker` for an
/// epoch precedes that epoch's `Finalizer` in its own queue, and the coordinator
/// sends the `Finalizer` only once every sink acked, which waits on every live
/// partition's marker copy (or its stream ending).
pub(super) struct ProgressTracker<P: Progress> {
    state_backend: Arc<dyn StateOperatorBackend<P::Persisted>>,
    state_key: StateKey,
    state: Mutex<TrackerState<P>>,
    /// Serializes persists so an older epoch's `put` can never land after a
    /// newer one's.
    persist_lock: tokio::sync::Mutex<()>,
}

struct TrackerState<P> {
    progress: P,
    persisted_epoch: Option<CheckpointEpoch>,
    /// Files each partition has fully emitted but not persisted yet, in
    /// emission order.
    pending: Vec<Vec<FileKey>>,
    /// Files each partition has already persisted.
    persisted: Vec<usize>,
    /// The file each partition is reading, and how many of its rows it emitted.
    reading: Vec<Option<PartialFile>>,
    /// Whether each partition's stream has ended.
    ended: Vec<bool>,
    /// A partition ended with rows it could not send.
    torn: bool,
    snapshots: BTreeMap<CheckpointEpoch, HashMap<usize, Snapshot>>,
}

/// What a partition had emitted when it drained an epoch's `Marker`.
struct Snapshot {
    /// A total, not a position in `pending`, so a persist draining that list
    /// leaves the other epochs' snapshots valid.
    files: usize,
    reading: Option<PartialFile>,
}

impl<P> TrackerState<P> {
    /// How many of each partition's pending files precede `epoch`'s marker.
    fn pending_before(&self, epoch: &CheckpointEpoch) -> Vec<usize> {
        let recorded = self.snapshots.get(epoch);
        (0..self.pending.len())
            .map(
                |partition| match recorded.and_then(|counts| counts.get(&partition)) {
                    Some(emitted) => emitted.files.saturating_sub(self.persisted[partition]),
                    // An ended stream that never carried the epoch's marker
                    // precedes it at every merge point, so all of its files count.
                    None if self.ended[partition] => self.pending[partition].len(),
                    // Unreachable for a partition subscribed before the marker
                    // (see the type docs); counting nothing is safe.
                    None => 0,
                },
            )
            .collect()
    }
}

impl<P: Progress> TrackerState<P> {
    /// Folds what each partition emitted before `epoch`'s marker into the
    /// progress, and returns it with how many of each one's pending files that
    /// took. Folding an epoch again changes nothing.
    fn fold(&mut self, epoch: &CheckpointEpoch) -> (P::Persisted, Vec<usize>) {
        let counted = self.pending_before(epoch);
        let files: Vec<FileKey> = self
            .pending
            .iter()
            .zip(&counted)
            .flat_map(|(files, count)| files[..*count].iter().cloned())
            .collect();
        let snapshots = self.snapshots.get(epoch);
        let reading: Vec<PartialFile> = (0..self.reading.len())
            .filter_map(|partition| {
                match snapshots.and_then(|snapshots| snapshots.get(&partition)) {
                    Some(snapshot) => snapshot.reading.clone(),
                    None if self.ended[partition] => started(&self.reading[partition]),
                    None => None,
                }
            })
            .collect();
        let partial = self.progress.partial();
        partial.retain(|partial| {
            !files.contains(&partial.file)
                && !reading.iter().any(|reading| reading.file == partial.file)
        });
        partial.extend(reading);
        (self.progress.commit(files), counted)
    }
}

/// `reading`, if any of its rows were emitted.
fn started(reading: &Option<PartialFile>) -> Option<PartialFile> {
    reading.clone().filter(|reading| reading.rows > 0)
}

impl<P: Progress> ProgressTracker<P> {
    pub(super) fn new(
        state_backend: Arc<dyn StateOperatorBackend<P::Persisted>>,
        state_key: StateKey,
        progress: P,
        partitions: usize,
    ) -> Self {
        Self {
            state_backend,
            state_key,
            state: Mutex::new(TrackerState {
                progress,
                persisted_epoch: None,
                pending: vec![Vec::new(); partitions],
                persisted: vec![0; partitions],
                reading: vec![None; partitions],
                ended: vec![false; partitions],
                torn: false,
                snapshots: BTreeMap::new(),
            }),
            persist_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub(super) fn advance(&self, partition: usize, file: FileKey) {
        let mut state = self.state();
        state.reading[partition] = None;
        state.pending[partition].push(file);
    }

    /// Starts tracking the rows of `file`, and returns how many of them the
    /// persisted progress holds already.
    pub(super) fn open(&self, partition: usize, file: FileKey) -> u64 {
        let mut state = self.state();
        let partial = state.progress.partial();
        let rows = partial
            .iter()
            .find(|partial| partial.file == file)
            .map_or(0, |partial| partial.rows);
        partial.retain(|partial| {
            let changed = partial.file != file && partial.file.path == file.path;
            if changed {
                warn!(
                    "File '{}' changed after a checkpoint took {} of its rows; reading it again \
                     from the start, so the tables get those rows again",
                    file.path, partial.rows
                );
            }
            !changed
        });
        state.reading[partition] = Some(PartialFile { file, rows });
        rows
    }

    /// Counts `rows` emitted of the file last passed to [`Self::open`].
    pub(super) fn emitted(&self, partition: usize, rows: usize) {
        if let Some(reading) = &mut self.state().reading[partition] {
            reading.rows += rows as u64;
        }
    }

    pub(super) fn snapshot(&self, partition: usize, epoch: &CheckpointEpoch) {
        let mut state = self.state();
        let snapshot = Snapshot {
            files: state.persisted[partition] + state.pending[partition].len(),
            reading: started(&state.reading[partition]),
        };
        state
            .snapshots
            .entry(epoch.clone())
            .or_default()
            .insert(partition, snapshot);
    }

    /// Marks `partition`'s stream as ended, returning whether it was the last
    /// partition still reading. `clean` unless rows it counted were not sent.
    pub(super) fn finish(&self, partition: usize, clean: bool) -> bool {
        let mut state = self.state();
        state.torn |= !clean;
        state.ended[partition] = true;
        state.ended.iter().all(|ended| *ended)
    }

    /// Puts the progress into every commit of `tables`.
    pub(super) fn track(self: &Arc<Self>, tables: &TableSource) -> Result<()> {
        let tracker = Arc::clone(self);
        tables.track(0, move |epoch| {
            let progress = tracker.at(&CheckpointEpoch(epoch));
            progress
                .map(|progress| Ok(vec![entry(tracker.state_key.0.clone(), &progress)?]))
                .transpose()
        })
    }

    /// The progress at `epoch`. `None` if a partition neither drained its marker
    /// nor ended.
    fn at(&self, epoch: &CheckpointEpoch) -> Option<P::Persisted> {
        let mut state = self.state();
        let snapshots = state.snapshots.get(epoch);
        let complete = (0..state.ended.len()).all(|partition| {
            state.ended[partition] || snapshots.is_some_and(|s| s.contains_key(&partition))
        });
        (complete && !state.torn).then(|| state.fold(epoch).0)
    }

    pub(super) fn with_progress<R>(&self, access: impl FnOnce(&mut P) -> R) -> R {
        access(&mut self.state().progress)
    }

    /// Commits the files each partition emitted before `epoch`'s marker and
    /// `put`s the result once. Epochs at or below the last one persisted are
    /// no-ops, so each partition can handle its own copy of the same `Finalizer`.
    pub(super) async fn persist(&self, epoch: &CheckpointEpoch) -> DataFusionResult<()> {
        let _serialized = self.persist_lock.lock().await;
        let (persisted, counted) = {
            let mut guard = self.state();
            let state = &mut *guard;
            if state
                .persisted_epoch
                .as_ref()
                .is_some_and(|last| last >= epoch)
            {
                return Ok(());
            }
            state.fold(epoch)
        };

        debug!(
            "Persisting file source progress {:?} on finalize of epoch {:?}",
            persisted, epoch
        );
        self.state_backend
            .put(self.state_key.clone(), persisted)
            .await
            .map_err(to_df_err)?;

        // Partitions may have emitted more during the `put`; only each one's
        // counted prefix is persisted now.
        let mut guard = self.state();
        let state = &mut *guard;
        for (partition, count) in counted.into_iter().enumerate() {
            state.pending[partition].drain(..count);
            state.persisted[partition] += count;
        }
        state.snapshots.retain(|recorded, _| recorded > epoch);
        state.persisted_epoch = Some(epoch.clone());
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn pending(&self, partition: usize) -> Vec<FileKey> {
        self.state().pending[partition].clone()
    }

    fn state(&self) -> MutexGuard<'_, TrackerState<P>> {
        self.state
            .lock()
            .expect("file source progress tracker mutex poisoned")
    }
}
