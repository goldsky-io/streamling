use crate::operators::{
    broadcast, checkpointable, external_handlers, rebatch, repartition, wasm_runner, wrapping,
};
use crate::plugin;
use async_trait::async_trait;
use datafusion::common::internal_err;
use datafusion::execution::SessionState;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use std::sync::Arc;

/// The physical plan of a single-input extension node's input, as
/// `PhysicalPlanner::create_physical_plan` would return it, built from the
/// input DataFusion has already planned bottom-up.
///
/// Planning the logical input again would re-plan every extension node below
/// it, which re-plans its own input: the work doubles at each nested node.
/// The input is optimized here because some extensions hide it from the
/// final optimizer pass (a scan-shared producer, the multi-sink's sinks).
pub(crate) fn planned_input(
    physical_inputs: &[Arc<dyn ExecutionPlan>],
    session_state: &SessionState,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    let [input] = physical_inputs else {
        return internal_err!(
            "extension node expects one input, got {}",
            physical_inputs.len()
        );
    };
    DefaultPhysicalPlanner::default().optimize_physical_plan(
        Arc::clone(input),
        session_state,
        |_, _| {},
    )
}

#[derive(Debug)]
pub struct StreamlingQueryPlanner {}

impl Default for StreamlingQueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamlingQueryPlanner {
    pub fn new() -> Self {
        Self {}
    }
}

#[async_trait]
impl QueryPlanner for StreamlingQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let physical_planner = DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(external_handlers::ExternalHandlerExtensionPlanner {}),
            Arc::new(broadcast::MultiSinkExtensionPlanner {}),
            Arc::new(checkpointable::CheckpointableExtensionPlanner {}),
            Arc::new(rebatch::RebatchExtensionPlanner {}),
            Arc::new(repartition::RepartitionExtensionPlanner {}),
            Arc::new(wrapping::WrappingExtensionPlanner {}),
            Arc::new(wasm_runner::WasmRunnerExtensionPlanner {}),
            Arc::new(plugin::operator::PluginExtensionPlanner {}),
        ]);
        // Delegate most work of physical planning to the default physical planner
        physical_planner
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::checkpointable::CheckpointableNode;
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use datafusion::catalog::Session;
    use datafusion::datasource::{TableProvider, TableType, provider_as_source};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::{Expr, Extension, LogicalPlanBuilder};
    use datafusion::physical_plan::empty::EmptyExec;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct CountingScans(Arc<AtomicUsize>);

    #[async_trait]
    impl TableProvider for CountingScans {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]))
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Arc::new(EmptyExec::new(self.schema())))
        }
    }

    /// Each transform is two nested extension nodes, so a pipeline a few
    /// transforms deep used to plan its sources thousands of times.
    #[tokio::test]
    async fn nested_extension_nodes_plan_their_input_once() {
        let scans = Arc::new(AtomicUsize::new(0));
        let mut plan = LogicalPlanBuilder::scan(
            "src",
            provider_as_source(Arc::new(CountingScans(Arc::clone(&scans)))),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        for depth in 0..12 {
            plan = LogicalPlan::Extension(Extension {
                node: Arc::new(CheckpointableNode::new(plan, 10, format!("t{depth}"))),
            });
        }
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            .build();

        state.create_physical_plan(&plan).await.unwrap();

        assert_eq!(scans.load(Ordering::Relaxed), 1);
    }
}
