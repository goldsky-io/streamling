use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Rows of the newest checkpoints stay for longer than their own epoch: some
/// sources save a position up to one checkpoint late and start from the batch
/// before it, and rows of one source partition can pass the marker of another.
const EXTRA_EPOCHS_KEPT: u64 = 2;

/// How long a run keeps the rows that earlier runs left, counted from its own
/// first rows: a source that can't connect yet hasn't replayed anything. The
/// replay after a crash has to find them, and only the source knows when it is
/// over.
const EARLIER_RUNS_KEPT_FOR: Duration = Duration::from_secs(60 * 60);

/// One start for the whole process, because two sinks can write to the same
/// landing table and must not take each other's rows for those of another run.
static RUN_STARTED: LazyLock<i64> = LazyLock::new(|| unix_nanos() & !1);

/// The checkpoint epochs of the rows that a sink put in a landing table.
///
/// Epochs start at 1 again in every run, so a row is stamped with the time at
/// which its epoch began. The rows of an earlier run then stay until the
/// replay writes them again, instead of being taken for finalized ones.
///
/// Stamps are even. A row of an earlier run that is written again gets the odd
/// number after the stamp: a replay can hold its key and op several times, so
/// it hides the next ones for as long as a crash can need it.
#[derive(Debug)]
pub struct LandingEpochs {
    first_rows: Option<Instant>,
    /// Every stamp of an earlier run is below this one.
    first_stamp: i64,
    earlier_runs_removed: bool,
    /// (epoch, stamp), oldest first. Epoch 0 holds the rows before any marker.
    epochs: Vec<(u64, i64)>,
    last_finalized: u64,
}

/// The rows to delete once an epoch is finalized.
#[derive(Debug, PartialEq, Eq)]
pub struct Finalized {
    pub stamps: Vec<i64>,
    /// Rows with a lower stamp are left from earlier runs.
    pub earlier_than: Option<i64>,
}

/// What an INSERT into the landing table stamps its rows with, and what it
/// needs to tell a new row from a replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandingStamps {
    pub stamp: i64,
    /// Stamps of this run's finalized epochs. A run doesn't replay its own
    /// rows, so the same key and op again is a new row.
    pub settled: Vec<i64>,
    /// Rows with a lower stamp are left from earlier runs.
    pub first_stamp: i64,
}

impl LandingEpochs {
    pub fn new() -> Self {
        Self::starting_at(*RUN_STARTED)
    }

    fn starting_at(first_stamp: i64) -> Self {
        Self {
            first_rows: None,
            first_stamp,
            earlier_runs_removed: false,
            epochs: vec![(0, first_stamp)],
            last_finalized: 0,
        }
    }

    /// The stamps for the rows written now.
    pub fn stamps(&mut self) -> LandingStamps {
        self.first_rows.get_or_insert_with(Instant::now);
        LandingStamps {
            stamp: self.stamp(),
            settled: self
                .epochs
                .iter()
                .filter(|(epoch, _)| *epoch < self.last_finalized)
                .map(|(_, stamp)| *stamp)
                .collect(),
            first_stamp: self.first_stamp,
        }
    }

    fn stamp(&self) -> i64 {
        self.epochs
            .last()
            .map_or(self.first_stamp, |(_, stamp)| *stamp)
    }

    /// The stamp comes from the marker, so it is the same in every write
    /// stream and sink that the marker reaches.
    pub fn marker(&mut self, epoch: u64, created_at_ms: u64) {
        if self.epochs.last().is_none_or(|(last, _)| epoch > *last) {
            let created_at = Duration::from_millis(created_at_ms).as_nanos() as i64;
            self.epochs.push((epoch, created_at.max(self.stamp() + 2)));
        }
    }

    pub fn finalized(&mut self, epoch: u64) -> Finalized {
        self.last_finalized = self.last_finalized.max(epoch);
        let due = !self.earlier_runs_removed
            && self
                .first_rows
                .is_some_and(|since| since.elapsed() >= EARLIER_RUNS_KEPT_FOR);
        Finalized {
            stamps: self
                .epochs
                .iter()
                .filter(|(e, _)| e + EXTRA_EPOCHS_KEPT < epoch)
                .flat_map(|(_, stamp)| [*stamp, *stamp + 1])
                .collect(),
            earlier_than: due.then_some(self.first_stamp),
        }
    }

    /// Forgets what [`Self::finalized`] returned, once those rows are deleted.
    pub fn deleted(&mut self, rows: &Finalized) {
        self.epochs
            .retain(|(_, stamp)| !rows.stamps.contains(stamp));
        self.earlier_runs_removed |= rows.earlier_than.is_some();
    }
}

fn unix_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_finalizer_deletes_the_epochs_that_no_replay_reaches() {
        let mut landing = LandingEpochs::new();
        let mut stamps = vec![landing.stamp()];
        for epoch in 1..=4 {
            landing.marker(epoch, 0);
            stamps.push(landing.stamp());
            // Another partition's copy of the marker.
            landing.marker(epoch, 0);
            assert_eq!(landing.stamp(), stamps[epoch as usize]);
        }
        let with_replayed = |stamps: &[i64]| -> Vec<i64> {
            stamps
                .iter()
                .flat_map(|stamp| [*stamp, stamp + 1])
                .collect()
        };

        assert!(landing.finalized(2).stamps.is_empty());
        let rows = landing.finalized(4);
        assert_eq!(rows.stamps, with_replayed(&stamps[..2]));
        assert_eq!(landing.finalized(4), rows, "a failed delete is repeated");
        landing.deleted(&rows);
        assert!(landing.finalized(4).stamps.is_empty());
        assert_eq!(landing.finalized(5).stamps, with_replayed(&stamps[2..3]));
    }

    #[test]
    fn the_rows_of_a_finalized_epoch_stop_hiding_new_ones() {
        let mut landing = LandingEpochs::new();
        let first = landing.stamp();
        landing.marker(1, 0);
        assert!(landing.stamps().settled.is_empty());
        landing.finalized(1);
        assert_eq!(landing.stamps().settled, [first]);
        assert_eq!(landing.stamps().stamp, landing.stamp());
        landing.finalized(0);
        assert_eq!(landing.stamps().settled, [first], "a late Finalizer");
    }

    #[test]
    fn two_sinks_of_one_run_give_an_epoch_the_same_stamp() {
        let mut sinks = [LandingEpochs::new(), LandingEpochs::new()];
        let now_ms = unix_nanos() as u64 / 1_000_000;
        for epoch in 1..=2 {
            for sink in &mut sinks {
                sink.marker(epoch, now_ms + epoch);
            }
            assert_eq!(sinks[0].stamps(), sinks[1].stamps());
            assert_eq!(sinks[0].stamp() % 2, 0);
        }
    }

    #[test]
    fn the_rows_of_an_earlier_run_outlast_its_replay() {
        let mut landing = LandingEpochs::new();
        landing.marker(1, 0);
        assert_eq!(landing.finalized(1).earlier_than, None);

        landing.stamps();
        assert_eq!(landing.finalized(1).earlier_than, None);

        landing.first_rows = Some(Instant::now() - EARLIER_RUNS_KEPT_FOR);
        let rows = landing.finalized(1);
        assert_eq!(rows.earlier_than, Some(landing.first_stamp));
        landing.deleted(&rows);
        assert_eq!(landing.finalized(1).earlier_than, None);
    }
}
