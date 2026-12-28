//! The SQL of a side output, compiled to run on each batch of the node it reads.

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::datasource::{empty::EmptyTable, provider_as_source};
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use std::sync::Arc;

use crate::operators::filter::batch_filter;
use crate::operators::projection::batch_project;
use crate::operators::wrapping::{node_input_state, optimize_node_input};
use crate::session::compile_analyzed_expr;
use crate::streamling_user_err;
use crate::table::read::bind_table_marks;

/// Projections and filters over the rows of one node.
#[derive(Debug)]
pub(crate) struct BatchQuery {
    steps: Vec<Step>,
}

#[derive(Debug)]
enum Step {
    Filter(Arc<dyn PhysicalExpr>),
    Project(Vec<Arc<dyn PhysicalExpr>>, SchemaRef),
    /// The optimizer found that no row passes the filters.
    NoRows(SchemaRef),
}

impl BatchQuery {
    /// Compiles `plan` as a SQL transform runs it.
    pub(crate) fn optimized(state: &SessionState, plan: &LogicalPlan) -> Result<Self> {
        // The source would take the filters over.
        let plan = plan
            .clone()
            .transform_down(|plan| {
                Ok(match plan {
                    LogicalPlan::TableScan(mut scan) => {
                        let rows = EmptyTable::new(scan.source.schema());
                        scan.source = provider_as_source(Arc::new(rows));
                        Transformed::yes(LogicalPlan::TableScan(scan))
                    }
                    plan => Transformed::no(plan),
                })
            })
            .data()?;
        Self::compile(state, &optimize_node_input(state, &plan)?)
    }

    /// Compiles `plan` without the optimizer: in DataFusion 54 it unwraps casts
    /// that round or truncate, which changes the rows a filter keeps.
    pub(crate) fn analyzed(state: &SessionState, plan: LogicalPlan) -> Result<Self> {
        let state = &node_input_state(state);
        let plan = state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})?;
        Self::compile(state, &plan)
    }

    fn compile(state: &SessionState, plan: &LogicalPlan) -> Result<Self> {
        let mut steps = vec![];
        add_steps(state, plan, &mut steps)?;
        Ok(Self { steps })
    }

    pub(crate) fn evaluate(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        self.steps
            .iter()
            .try_fold(batch.clone(), |batch, step| match step {
                Step::Filter(predicate) => batch_filter(&batch, predicate),
                Step::Project(exprs, schema) => batch_project(&batch, exprs, schema),
                Step::NoRows(schema) => Ok(RecordBatch::new_empty(Arc::clone(schema))),
            })
    }
}

/// Appends the steps of `plan`, and returns the schema of the rows they give.
fn add_steps(state: &SessionState, plan: &LogicalPlan, steps: &mut Vec<Step>) -> Result<SchemaRef> {
    match plan {
        LogicalPlan::Projection(projection) => {
            let input = add_steps(state, &projection.input, steps)?;
            let exprs = projection
                .expr
                .iter()
                .zip(projection.schema.fields())
                .map(|(expr, field)| {
                    let expr = compile_analyzed_expr(state, expr, projection.input.schema())?;
                    Ok(ProjectionExpr::new(bind_table_marks(expr)?, field.name()))
                })
                .collect::<Result<Vec<_>>>()?;
            add_projection(ProjectionExprs::new(exprs), &input, steps)
        }
        LogicalPlan::Filter(filter) => {
            let schema = add_steps(state, &filter.input, steps)?;
            let predicate = compile_analyzed_expr(state, &filter.predicate, filter.input.schema())?;
            steps.push(Step::Filter(bind_table_marks(predicate)?));
            Ok(schema)
        }
        LogicalPlan::SubqueryAlias(alias) => add_steps(state, &alias.input, steps),
        LogicalPlan::TableScan(scan) if scan.filters.is_empty() && scan.fetch.is_none() => {
            let schema = scan.source.schema();
            match &scan.projection {
                Some(columns) => {
                    let columns = ProjectionExprs::from_indices(columns, &schema);
                    add_projection(columns, &schema, steps)
                }
                None => Ok(schema),
            }
        }
        LogicalPlan::Extension(_) => Ok(Arc::clone(plan.schema().inner())),
        LogicalPlan::EmptyRelation(relation) if !relation.produce_one_row => {
            let schema = Arc::clone(relation.schema.inner());
            steps.push(Step::NoRows(Arc::clone(&schema)));
            Ok(schema)
        }
        _ => Err(streamling_user_err!(
            "only Projection and Filter SQL queries are supported, got {}",
            plan.display()
        )
        .into()),
    }
}

fn add_projection(
    exprs: ProjectionExprs,
    input: &SchemaRef,
    steps: &mut Vec<Step>,
) -> Result<SchemaRef> {
    let schema = Arc::new(exprs.project_schema(input)?);
    let exprs = exprs.iter().map(|expr| Arc::clone(&expr.expr)).collect();
    steps.push(Step::Project(exprs, Arc::clone(&schema)));
    Ok(schema)
}
