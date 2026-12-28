use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use streamling_core::utils::pg::{FinalizedStamps, STAMP_RUNS};

/// How long the rows of other runs are kept. A killed run, or one that a rolling
/// update replaces, leaves rows that the next one reads again. Those are deleted
/// like its own once it wrote them; this is for the rest.
const OTHER_RUNS_KEPT_FOR: Duration = Duration::from_secs(10 * 60);

fn unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos() as u64)
}

/// The checkpoint epochs of the rows that a sink puts in a landing table.
///
/// Epochs start at 1 again in every run, so a row is stamped with the time at
/// which its epoch began instead, in Unix nanoseconds. That time is only exact to
/// the millisecond, and the digits after it are those of the time at which the
/// sink was created. So a sink can tell its rows from those of another run, which
/// it may have to read again and must not count twice, and from those of another
/// sink of its own run, whose source saves its position at another time.
///
/// A sink creates one, and each of its write streams starts with a clone: they
/// all get a finalizer once every partition of the source saved its position.
#[derive(Clone, Debug)]
pub struct LandingEpochs {
    /// (epoch, stamp) of the rows not deleted yet, oldest first and never empty.
    /// Epoch 0 holds the rows before any marker.
    epochs: Vec<(u64, u64)>,
    first_rows: Option<Instant>,
}

impl LandingEpochs {
    pub fn new() -> Self {
        Self::created_at(unix_nanos())
    }

    fn created_at(created_at: u64) -> Self {
        Self {
            epochs: vec![(0, created_at)],
            first_rows: None,
        }
    }

    /// The stamp for the rows written now.
    pub fn stamp(&mut self) -> u64 {
        self.first_rows.get_or_insert_with(Instant::now);
        self.newest().1
    }

    fn newest(&self) -> (u64, u64) {
        *self
            .epochs
            .last()
            .expect("the newest epoch is never removed")
    }

    /// The rows written from now on come after the marker of `epoch`.
    ///
    /// The stamp comes from the marker, so it is the same in every write stream
    /// that the marker reaches.
    pub fn marker(&mut self, epoch: u64, created_at_ms: u64) {
        let (newest, stamp) = self.newest();
        if epoch > newest {
            let created_at = created_at_ms * STAMP_RUNS + stamp % STAMP_RUNS;
            self.epochs
                .push((epoch, created_at.max(stamp + STAMP_RUNS)));
        }
    }

    /// The rows that no restart reads again once `epoch` is finalized: those
    /// that came before its marker.
    pub fn finalized(&mut self, epoch: u64) -> FinalizedStamps {
        let newest = self.newest().0;
        self.epochs.retain(|(e, _)| *e >= epoch.min(newest));
        let before = self.epochs[0].1;
        let replay_is_over = self
            .first_rows
            .is_some_and(|since| since.elapsed() >= OTHER_RUNS_KEPT_FOR);
        let kept_since = unix_nanos().saturating_sub(OTHER_RUNS_KEPT_FOR.as_nanos() as u64);
        FinalizedStamps {
            before,
            run: before % STAMP_RUNS,
            of_any_run_before: if replay_is_over {
                kept_since.min(before)
            } else {
                0
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_finalizer_deletes_the_rows_before_its_marker() {
        let mut landing = LandingEpochs::new();
        let mut stamps = vec![landing.stamp()];
        for epoch in 1..=3 {
            landing.marker(epoch, 0);
            stamps.push(landing.stamp());
            // Another partition's copy of the marker.
            landing.marker(epoch, 0);
            assert_eq!(landing.stamp(), stamps[epoch as usize]);
        }
        assert!(stamps.is_sorted_by(|a, b| a < b));

        assert_eq!(landing.finalized(1).before, stamps[1]);
        assert_eq!(landing.finalized(3).before, stamps[3]);
        assert_eq!(landing.finalized(2).before, stamps[3], "a late Finalizer");
        assert_eq!(landing.finalized(9).before, stamps[3], "no marker came");
        assert_eq!(landing.stamp(), stamps[3]);
    }

    #[test]
    fn only_the_write_streams_of_one_sink_give_an_epoch_the_same_stamp() {
        let sink = LandingEpochs::new();
        let mut streams = [sink.clone(), sink, LandingEpochs::new()];
        let now_ms = unix_nanos() / STAMP_RUNS;
        for epoch in 1..=2 {
            for stream in &mut streams {
                stream.marker(epoch, now_ms + epoch);
            }
            assert_eq!(streams[0].stamp(), streams[1].stamp());
            let [run, _, other] = streams.each_mut().map(|s| s.finalized(epoch).run);
            assert_ne!(run, other);
        }
    }

    #[test]
    fn a_stamp_tells_the_time_and_the_sink() {
        let mut landing = LandingEpochs::created_at(5_000_123);
        for (epoch, created_at_ms, stamp) in [(1, 7, 7_000_123), (2, 6, 8_000_123)] {
            landing.marker(epoch, created_at_ms);
            assert_eq!(landing.stamp(), stamp);
            assert_eq!(landing.finalized(epoch).run, 123);
        }
    }

    #[test]
    fn the_rows_of_another_run_outlast_the_replay() {
        let mut landing = LandingEpochs::new();
        landing.marker(1, 0);
        assert_eq!(landing.finalized(1).of_any_run_before, 0);
        landing.stamp();
        assert_eq!(landing.finalized(1).of_any_run_before, 0);

        landing.first_rows = Some(Instant::now() - OTHER_RUNS_KEPT_FOR);
        let kept_for = OTHER_RUNS_KEPT_FOR.as_nanos() as u64;
        let earliest = unix_nanos() - kept_for;
        let deleted = landing.finalized(1).of_any_run_before;
        assert!((earliest..=unix_nanos() - kept_for).contains(&deleted));

        // Its own rows stay until their epoch is finalized.
        let mut slow = LandingEpochs::created_at(123);
        slow.first_rows = landing.first_rows;
        assert_eq!(slow.finalized(1).of_any_run_before, 123);
    }
}
