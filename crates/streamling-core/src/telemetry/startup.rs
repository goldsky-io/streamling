//! Startup phases recorded once per start in
//! [`STARTUP_PHASE_DURATION`](crate::telemetry::recorder::STARTUP_PHASE_DURATION).

use crate::telemetry::recorder::MetricsRecorder;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Loading and initializing the plugins.
pub const PLUGIN_LOAD: &str = "plugin_load";
/// Building the source providers.
pub const BUILD_SOURCES: &str = "build_sources";
/// Building the logical and physical plans.
pub const PLAN: &str = "plan";
/// Process start to the point where the streams start to execute.
pub const TOTAL_TO_EXECUTE: &str = "total_to_execute";
/// A Kafka source instance: `subscribe` to its first assignment.
pub const KAFKA_ASSIGNMENT: &str = "kafka_assignment";
/// A Kafka source instance: its first assignment to the end of its startup
/// wait for that assignment.
pub const KAFKA_ASSIGNMENT_WAIT: &str = "kafka_assignment_wait";
/// A Kafka source instance: reading its offsets from the state backend.
pub const KAFKA_STATE_READ: &str = "kafka_state_read";
/// A Kafka source instance: seeking its assignment to its starting offsets.
pub const KAFKA_SEEK: &str = "kafka_seek";
/// A source stream: its start to its first batch with rows.
pub const FIRST_BATCH: &str = "first_batch";

/// The process-wide startup phases. Each records as it ends once a recorder is
/// attached; until then it is held: plugins load before the pipeline's metric
/// metadata is known.
#[derive(Clone)]
pub struct ProcessStartup {
    started_at: Instant,
    pending: Vec<(&'static str, Duration)>,
    recorder: Option<Arc<MetricsRecorder>>,
}

impl ProcessStartup {
    pub fn new(started_at: Instant) -> Self {
        Self {
            started_at,
            pending: Vec::new(),
            recorder: None,
        }
    }

    /// Records the phases held so far on `recorder`, and every later one as it
    /// ends.
    pub fn attach(&mut self, recorder: Arc<MetricsRecorder>) {
        for (phase, duration) in self.pending.drain(..) {
            recorder.record_startup_phase(phase, duration);
        }
        self.recorder = Some(recorder);
    }

    /// Ends `phase`, which began at `phase_start`.
    pub fn end_phase(&mut self, phase: &'static str, phase_start: Instant) {
        let duration = phase_start.elapsed();
        match &self.recorder {
            Some(recorder) => recorder.record_startup_phase(phase, duration),
            None => self.pending.push((phase, duration)),
        }
    }

    /// Ends [`TOTAL_TO_EXECUTE`], which began with the process.
    pub fn end_total(&mut self) {
        self.end_phase(TOTAL_TO_EXECUTE, self.started_at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::recorder::get_metrics_recorder;
    use crate::telemetry::recorder::test_support::{
        TEST_LOCK, init_recorder_with_node, startup_phase_samples,
    };

    const PROCESS_PHASES: [&str; 4] = [PLUGIN_LOAD, BUILD_SOURCES, PLAN, TOTAL_TO_EXECUTE];

    /// Each process phase records one observation under its own `phase` label,
    /// as soon as it ends once a recorder is attached, including one that ended
    /// before.
    #[test]
    fn each_process_phase_records_once() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let before = PROCESS_PHASES.map(|phase| startup_phase_samples(phase, None));
        let recorded =
            |phase: &str, index: usize| startup_phase_samples(phase, None) - before[index];

        // A zero duration records nothing; every phase here lasts 5ms.
        let earlier = || Instant::now() - Duration::from_millis(5);
        let mut startup = ProcessStartup::new(earlier());
        startup.end_phase(PLUGIN_LOAD, earlier());
        init_recorder_with_node("startup::process_phases");
        assert_eq!(
            recorded(PLUGIN_LOAD, 0),
            0,
            "held until a recorder is attached"
        );
        startup.attach(get_metrics_recorder());
        assert_eq!(recorded(PLUGIN_LOAD, 0), 1);
        startup.end_phase(BUILD_SOURCES, earlier());
        assert_eq!(recorded(BUILD_SOURCES, 1), 1, "recorded as it ends");
        startup.end_phase(PLAN, earlier());
        startup.end_total();

        for (index, phase) in PROCESS_PHASES.iter().enumerate() {
            assert_eq!(recorded(phase, index), 1, "phase {phase}");
        }
    }
}
