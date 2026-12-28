//! Which subqueries a SQL transform can run. A stream has no end, so whatever
//! has to read one to its end never yields a row. A subquery that takes only
//! its first rows would have to read a source, with its position and its
//! consumer group, a second time.

use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchemaRef, JoinType, Result, TableReference};
use datafusion::config::OptimizerOptions;
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, LogicalPlan, TableScan};
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_optimizer::sanity_checker::check_finiteness_requirements;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::sync::Arc;

use crate::operators::wrapping::WrappingSourceTableProvider;
use crate::streamling_user_err;

/// Whether `plan` is where a transform reads a source or another node.
pub(crate) fn is_stream(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => source_as_provider(&scan.source)
            .is_ok_and(|provider| provider.is::<WrappingSourceTableProvider>()),
        LogicalPlan::Extension(_) => true,
        _ => false,
    }
}

/// A scan with `schema` that DataFusion takes for one without an end.
pub(crate) fn endless_scan(schema: &DFSchemaRef) -> Result<LogicalPlan> {
    let stream = StreamingTable::try_new(Arc::clone(schema.inner()), vec![])?;
    Ok(LogicalPlan::TableScan(TableScan {
        table_name: TableReference::bare("stream"),
        source: provider_as_source(Arc::new(stream.with_infinite_table(true))),
        projection: None,
        projected_schema: Arc::clone(schema),
        filters: vec![],
        fetch: None,
    }))
}

/// Refuses the subqueries that are left in the optimized `plan`, but for the
/// scalar ones over constants.
pub(crate) fn refuse_leftover_subqueries(plan: &LogicalPlan) -> Result<()> {
    plan.apply_with_subqueries(|plan| {
        plan.apply_expressions(|expr| {
            expr.apply(|expr| match expr {
                Expr::InSubquery(_) | Expr::Exists(_) | Expr::SetComparison(_) => {
                    Err(unsupported(&format!("`{expr}` is not supported here")))
                }
                Expr::OuterReferenceColumn(..) => Err(unsupported(
                    "a subquery cannot read the columns of the outer query here",
                )),
                Expr::ScalarSubquery(subquery)
                    if subquery.subquery.exists(|plan| Ok(is_stream(plan)))? =>
                {
                    Err(unsupported(
                        "a subquery cannot read a source or a transform here",
                    ))
                }
                _ => Ok(TreeNodeRecursion::Continue),
            })
        })
    })?;
    Ok(())
}

/// Refuses a `plan` over [`endless_scan`]s that yields nothing before one ends.
pub(crate) fn refuse_waiting_for_a_stream(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    plan.apply(|plan| {
        if waits_for_a_stream(plan) {
            return Err(unsupported(
                "this query waits for the last row of a stream, which has none: `IN (SELECT ...)`, `EXISTS`, joins, aggregates, `DISTINCT` and `ORDER BY` in a subquery or UNION branch read all their input first",
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

fn waits_for_a_stream(plan: &Arc<dyn ExecutionPlan>) -> bool {
    // These gather the rows they match until they have a whole batch, or the
    // left rows that have a match until there are no more on the right.
    let gathers = plan.is::<HashJoinExec>()
        || plan
            .downcast_ref()
            .is_some_and(|join: &NestedLoopJoinExec| {
                join.filter()
                    .is_some_and(|filter| !filter.expression().is::<Literal>())
                    || matches!(
                        join.join_type(),
                        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
                    )
            });
    (gathers && plan.boundedness().is_unbounded())
        || check_finiteness_requirements(plan.as_ref(), &OptimizerOptions::default()).is_err()
}

fn unsupported(what: &str) -> DataFusionError {
    streamling_user_err!(
        "{what}. Write constants as a list, as in `k IN (1, 2)`. Keep the values of another source or transform in a dynamic table and test them with `dynamic_table_check`, or in a `table` or `table_agg` transform and read them with `lookup_eq`, `lookup_row` or `lookup_exists`"
    )
    .into()
}
