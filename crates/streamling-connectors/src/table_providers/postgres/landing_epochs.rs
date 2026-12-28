use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Rows of the newest checkpoints stay for longer than their own epoch: some
/// sources save a position up to one checkpoint late and start from the batch
/// before it, and rows of one source partition can pass the marker of another.
const EXTRA_EPOCHS_KEPT: u64 = 2;

/// How long a run keeps the rows that earlier runs left. The replay after a
/// crash has to find them, and only the source knows when it is over.
const EARLIER_RUNS_KEPT_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// The checkpoint epochs of the rows that a sink put in a landing table.
///
/// Epochs start at 1 again in every run, so a row is stamped with the time at
/// which its epoch began. The rows of an earlier run then stay until the
/// replay writes them again, instead of being taken for finalized ones.
#[derive(Debug)]
pub struct LandingEpochs {
    started: Instant,
    /// Every stamp of an earlier run is below this one.
    first_stamp: i64,
    earlier_runs_removed: bool,
    /// (epoch, stamp), oldest first. Epoch 0 holds the rows before any marker.
    epochs: Vec<(u64, i64)>,
}

/// The rows to delete once an epoch is finalized.
#[derive(Debug, PartialEq, Eq)]
pub struct Finalized {
    pub stamps: Vec<i64>,
    /// Rows with a lower stamp are left from earlier runs.
    pub earlier_than: Option<i64>,
}

impl LandingEpochs {
    pub fn new() -> Self {
        let first_stamp = unix_nanos();
        Self {
            started: Instant::now(),
            first_stamp,
            earlier_runs_removed: false,
            epochs: vec![(0, first_stamp)],
        }
    }

    /// The stamp of the rows written now.
    pub fn stamp(&self) -> i64 {
        self.epochs
            .last()
            .map_or(self.first_stamp, |(_, stamp)| *stamp)
    }

    pub fn marker(&mut self, epoch: u64) {
        if self.epochs.last().is_none_or(|(last, _)| epoch > *last) {
            self.epochs.push((epoch, unix_nanos()));
        }
    }

    pub fn finalized(&self, epoch: u64) -> Finalized {
        let due = !self.earlier_runs_removed && self.started.elapsed() >= EARLIER_RUNS_KEPT_FOR;
        Finalized {
            stamps: self
                .epochs
                .iter()
                .filter(|(e, _)| e + EXTRA_EPOCHS_KEPT < epoch)
                .map(|(_, stamp)| *stamp)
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
            landing.marker(epoch);
            stamps.push(landing.stamp());
            // Another partition's copy of the marker.
            landing.marker(epoch);
            assert_eq!(landing.stamp(), stamps[epoch as usize]);
        }

        assert!(landing.finalized(2).stamps.is_empty());
        let rows = landing.finalized(4);
        assert_eq!(rows.stamps, stamps[..2]);
        assert_eq!(landing.finalized(4), rows, "a failed delete is repeated");
        landing.deleted(&rows);
        assert!(landing.finalized(4).stamps.is_empty());
        assert_eq!(landing.finalized(5).stamps, stamps[2..3]);
    }

    #[test]
    fn the_rows_of_an_earlier_run_outlast_its_replay() {
        let earlier = LandingEpochs::new();
        let mut landing = LandingEpochs::new();
        landing.marker(1);
        assert_eq!(landing.finalized(1).earlier_than, None);

        landing.started = Instant::now() - EARLIER_RUNS_KEPT_FOR;
        let rows = landing.finalized(1);
        assert!(
            rows.earlier_than
                .is_some_and(|stamp| earlier.stamp() < stamp)
        );
        landing.deleted(&rows);
        assert_eq!(landing.finalized(1).earlier_than, None);
    }
}
