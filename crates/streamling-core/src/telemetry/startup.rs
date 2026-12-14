//! Startup phases recorded once per start in
//! [`STARTUP_PHASE_DURATION`](crate::telemetry::recorder::STARTUP_PHASE_DURATION).

use crate::telemetry::recorder::MetricsRecorder;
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
/// A Kafka source instance: reading its offsets from the state backend.
pub const KAFKA_STATE_READ: &str = "kafka_state_read";
/// A Kafka source instance: seeking its assignment to its starting offsets.
pub const KAFKA_SEEK: &str = "kafka_seek";
/// A source stream: its start to its first batch with rows.
pub const FIRST_BATCH: &str = "first_batch";

/// The process-wide startup phases, held until the metrics recorder exists:
/// plugins load before the pipeline's metric metadata is known.
#[derive(Debug, Clone)]
pub struct ProcessStartup {
    started_at: Instant,
    ended: Vec<(&'static str, Duration)>,
}

impl ProcessStartup {
    pub fn new(started_at: Instant) -> Self {
        Self {
            started_at,
            ended: Vec::new(),
        }
    }

    /// Ends `phase`, which began at `phase_start`.
    pub fn end_phase(&mut self, phase: &'static str, phase_start: Instant) {
        self.ended.push((phase, phase_start.elapsed()));
    }

    /// Ends [`TOTAL_TO_EXECUTE`], which began with the process.
    pub fn end_total(&mut self) {
        self.end_phase(TOTAL_TO_EXECUTE, self.started_at);
    }

    /// Records every phase ended since the last call.
    pub fn record(&mut self, recorder: &MetricsRecorder) {
        for (phase, duration) in self.ended.drain(..) {
            recorder.record_startup_phase(phase, duration);
        }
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
    /// including one that ended before the recorder was initialized.
    #[test]
    fn each_process_phase_records_once() {
        let _guard = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let before = PROCESS_PHASES.map(|phase| startup_phase_samples(phase, None));

        // A zero duration records nothing; every phase here lasts 5ms.
        let earlier = || Instant::now() - Duration::from_millis(5);
        let mut startup = ProcessStartup::new(earlier());
        startup.end_phase(PLUGIN_LOAD, earlier());
        init_recorder_with_node("startup::process_phases");
        let recorder = get_metrics_recorder();
        startup.record(&recorder);
        startup.end_phase(BUILD_SOURCES, earlier());
        startup.end_phase(PLAN, earlier());
        startup.end_total();
        startup.record(&recorder);
        startup.record(&recorder);

        for (phase, before) in PROCESS_PHASES.iter().zip(before) {
            assert_eq!(
                startup_phase_samples(phase, None) - before,
                1,
                "phase {phase}"
            );
        }
    }
}
