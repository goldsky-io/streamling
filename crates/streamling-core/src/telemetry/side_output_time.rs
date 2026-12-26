use crate::telemetry::node_time::NodeTime;
use crate::telemetry::task_wait::with_extension;
use datafusion::execution::TaskContext;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

/// Counts the work of a node's `SideOutputExec`s as the node's.
///
/// They run above the node's `WrappingExec`, which times everything between its
/// yields as `blocked`. So a `SideOutputExec` hands this down in the
/// `TaskContext`, the wrapper puts its own timers in, and each batch's side
/// outputs run on those: `busy` accrues and `blocked` doesn't.
#[derive(Debug, Default)]
pub struct SideOutputTime {
    /// A wrapper took it, so nothing below that wrapper is the same node.
    taken: AtomicBool,
    node: OnceLock<NodeTimers>,
}

#[derive(Debug, Clone, Default)]
struct NodeTimers {
    /// `None` for an operator that runs in a task: its own work goes on
    /// meanwhile, so the side outputs are in no state, like the wrapper's work.
    busy: Option<Arc<NodeTime>>,
    blocked: Option<Arc<NodeTime>>,
}

impl SideOutputTime {
    /// Side-output side: the context for the input. The side outputs before
    /// and after a source's filter share one.
    pub fn install(context: &Arc<TaskContext>) -> (Arc<TaskContext>, Arc<Self>) {
        let shared = context
            .session_config()
            .get_extension::<Self>()
            .filter(|time| !time.taken.load(Ordering::Acquire));
        if let Some(time) = shared {
            return (Arc::clone(context), time);
        }
        let time = Arc::new(Self::default());
        (with_extension(context, Arc::clone(&time)), time)
    }

    /// Wrapper side: what the side outputs right above it installed, if any.
    /// Call it before executing the input.
    pub fn take(context: &TaskContext) -> Option<Arc<Self>> {
        context
            .session_config()
            .get_extension::<Self>()
            .filter(|time| !time.taken.swap(true, Ordering::AcqRel))
    }

    /// Wrapper side: the node's timers. `blocked` is the one that runs while
    /// the side outputs hold a batch.
    pub fn set_node(&self, busy: Option<Arc<NodeTime>>, blocked: Option<Arc<NodeTime>>) {
        let _ = self.node.set(NodeTimers { busy, blocked });
    }

    /// Side-output side: work on a batch starts.
    pub fn start(&self) -> SideOutputWork {
        let timers = self.node.get().cloned().unwrap_or_default();
        if let Some(blocked) = &timers.blocked {
            blocked.pause();
        }
        if let Some(busy) = &timers.busy {
            busy.open();
        }
        SideOutputWork {
            timers,
            finished: false,
        }
    }
}

/// Work on one batch. Dropped without [`Self::finish`], it is not reported: it
/// ended in an error or a cancelled stream.
pub struct SideOutputWork {
    timers: NodeTimers,
    finished: bool,
}

impl SideOutputWork {
    pub fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for SideOutputWork {
    fn drop(&mut self) {
        if let Some(busy) = &self.timers.busy {
            if self.finished {
                busy.close();
            } else {
                busy.discard();
            }
        }
        if let Some(blocked) = &self.timers.blocked {
            blocked.resume();
        }
    }
}
