//! Compiled expressions for single-key SQL aggregation. A producer that owns a
//! complete partition (e.g. one EVM block) can finish it without retaining the
//! input rows. A changelog table uses the same expressions with sliding state.
use crate::error::Result;
use crate::{streamling_err, streamling_user_bail};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::compute::{filter, filter_record_batch, is_not_null};
use arrow::datatypes::SchemaRef;
use arrow::row::{RowConverter, SortField};
use datafusion::common::{DFSchemaRef, tree_node::TreeNode};
use datafusion::datasource::empty::EmptyTable;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Aggregate, EmitTo, Expr, LogicalPlan, Projection, Volatility};
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::{AggregateFunctionExpr, LoweredAggregateBuilder};
use datafusion::physical_plan::aggregates::{group_values::new_group_values, order::GroupOrdering};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// Filtered input keys and arguments for the compiled aggregate functions.
pub struct GroupInputs<'a> {
    key: ArrayRef,
    functions: &'a [Arc<AggregateFunctionExpr>],
    arguments: Vec<Vec<ArrayRef>>,
}

/// SQL group and projection expressions shared by table updates and complete partitions.
pub struct GroupedQuery {
    key: Arc<dyn PhysicalExpr>,
    key_schema: SchemaRef,
    filter: Option<Arc<dyn PhysicalExpr>>,
    converter: RowConverter,
    functions: Vec<Arc<AggregateFunctionExpr>>,
    arguments: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    projection: Vec<Arc<dyn PhysicalExpr>>,
    aggregate_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl GroupedQuery {
    /// Prepare a SELECT over a list of structs exposed as the single relation `items`.
    /// Each call to `complete` supplies all the items in one logical partition.
    pub async fn for_items(schema: SchemaRef, sql: &str) -> Result<Self> {
        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(EmptyTable::new(schema)))?;
        let state = ctx.state();
        let plan = state.create_logical_plan(sql).await?;
        let plan = state
            .analyzer()
            .execute_and_check(plan, state.config_options(), |_, _| {})?;
        let LogicalPlan::Projection(select) = &plan else {
            streamling_user_bail!("expected a SELECT over items")
        };
        let LogicalPlan::Aggregate(group) = select.input.as_ref() else {
            streamling_user_bail!("expected SELECT ... FROM items GROUP BY one key")
        };
        let (source, filter) = match group.input.as_ref() {
            LogicalPlan::Filter(filter) => (filter.input.as_ref(), Some(&filter.predicate)),
            source => (source, None),
        };
        if !matches!(source, LogicalPlan::TableScan(scan) if scan.table_name.table()=="items") {
            streamling_user_bail!("the aggregate must read only items")
        }
        for expr in group
            .group_expr
            .iter()
            .chain(&group.aggr_expr)
            .chain(&select.expr)
            .chain(filter)
        {
            if expr.exists(|e| Ok(matches!(e, Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_) | Expr::GroupingSet(_)) ||
                matches!(e,Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable)))? {
                streamling_user_bail!("item aggregation requires deterministic expressions without subqueries or grouping sets")
            }
        }
        let query = Self::compile(&state, source.schema(), group, select, filter)?;
        if !query.functions.iter().all(|f| {
            matches!(f.fun().name(), "sum" | "count" | "avg") && f.groups_accumulator_supported()
        }) {
            streamling_user_bail!("item aggregation supports vectorized SUM, COUNT and AVG")
        }
        Ok(query)
    }

    /// Fields returned for each distinct key.
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    /// Compile the analyzed projection and group expressions against the rows
    /// the caller supplies. The caller owns the input plan and its boundaries.
    pub fn compile(
        state: &SessionState,
        input: &DFSchemaRef,
        group: &Aggregate,
        select: &Projection,
        filter: Option<&Expr>,
    ) -> Result<Self> {
        let [key] = group.group_expr.as_slice() else {
            streamling_user_bail!("expected one GROUP BY expression")
        };
        let simplify = |expr: &Expr, schema: &DFSchemaRef| {
            ExprSimplifier::new(
                SimplifyContext::builder()
                    .with_schema(Arc::clone(schema))
                    .with_config_options(Arc::clone(state.config_options()))
                    .build(),
            )
            .simplify(expr.clone())
        };
        let compile = |expr: &Expr, schema: &DFSchemaRef| {
            state.create_physical_expr(simplify(expr, schema)?, schema)
        };
        let functions = group
            .aggr_expr
            .iter()
            .map(|expr| {
                let expr = expr.clone().unalias_nested().data;
                let Expr::AggregateFunction(f) = &expr else {
                    streamling_user_bail!("expected an aggregate function")
                };
                if f.params.distinct || f.params.filter.is_some() || !f.params.order_by.is_empty() {
                    streamling_user_bail!(
                        "distinct, filtered and ordered aggregate functions are unsupported"
                    );
                }
                let expr = simplify(&expr, input)?;
                Ok(LoweredAggregateBuilder::new(
                    &expr,
                    input,
                    input.inner(),
                    state.execution_props(),
                )
                .build()?
                .aggregate)
            })
            .collect::<Result<Vec<_>>>()?;
        let arguments = functions.iter().map(|f| f.expressions()).collect();
        Ok(Self {
            key_schema: Arc::new(group.schema.inner().project(&[0])?),
            key: compile(&key.clone().unalias_nested().data, input)?,
            filter: filter.map(|f| compile(f, input)).transpose()?,
            converter: RowConverter::new(vec![SortField::new(
                group.schema.field(0).data_type().clone(),
            )])?,
            functions,
            arguments,
            projection: select
                .expr
                .iter()
                .map(|e| compile(e, &group.schema))
                .collect::<datafusion::common::Result<_>>()?,
            aggregate_schema: Arc::clone(group.schema.inner()),
            output_schema: Arc::clone(select.schema.inner()),
        })
    }

    /// Aggregate implementations in SQL planning order.
    pub fn functions(&self) -> &[Arc<AggregateFunctionExpr>] {
        &self.functions
    }
    /// Key encoding used by the keyed table backend.
    pub fn converter(&self) -> &RowConverter {
        &self.converter
    }

    /// Apply the WHERE clause, discard null group keys and evaluate the aggregate arguments.
    pub fn inputs(&self, batch: &RecordBatch) -> Result<GroupInputs<'_>> {
        let batch = match &self.filter {
            Some(expr) => {
                let mask = expr.evaluate(batch)?.into_array(batch.num_rows())?;
                filter_record_batch(
                    batch,
                    mask.as_boolean_opt()
                        .ok_or_else(|| streamling_err!("group filter must return booleans"))?,
                )?
            }
            None => batch.clone(),
        };
        let key = self.key.evaluate(&batch)?.into_array(batch.num_rows())?;
        let (batch, key) = if key.null_count() > 0 {
            let keep = is_not_null(&key)?;
            (filter_record_batch(&batch, &keep)?, filter(&key, &keep)?)
        } else {
            (batch, key)
        };
        let arguments = self
            .arguments
            .iter()
            .map(|args| {
                args.iter()
                    .map(|a| a.evaluate(&batch)?.into_array(batch.num_rows()))
                    .collect::<datafusion::common::Result<Vec<_>>>()
            })
            .collect::<datafusion::common::Result<_>>()?;
        Ok(GroupInputs {
            key,
            functions: &self.functions,
            arguments,
        })
    }

    /// Project the group keys and aggregate values into the requested SELECT fields.
    pub fn project(&self, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
        let grouped = RecordBatch::try_new(Arc::clone(&self.aggregate_schema), columns)?;
        let columns = self
            .projection
            .iter()
            .map(|expr| expr.evaluate(&grouped)?.into_array(grouped.num_rows()))
            .collect::<datafusion::common::Result<_>>()?;
        Ok(RecordBatch::try_new(
            Arc::clone(&self.output_schema),
            columns,
        )?)
    }

    /// Evaluate a complete logical partition. The caller must collect all rows
    /// of the partition, including across transport batch boundaries.
    pub fn complete(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let input = self.inputs(batch)?;
        let mut groups = new_group_values(self.key_schema.clone(), &GroupOrdering::None)?;
        let mut indices = Vec::with_capacity(input.key.len());
        groups.intern(std::slice::from_ref(&input.key), &mut indices)?;
        let count = groups.len();
        let mut columns = groups.emit(EmitTo::All)?;
        columns.extend(input.fresh_values(&indices, count)?);
        self.project(columns)
    }
}

impl GroupInputs<'_> {
    pub fn key(&self) -> &ArrayRef {
        &self.key
    }
    pub fn arguments(&self) -> &[Vec<ArrayRef>] {
        &self.arguments
    }
    /// Fold every input row once, in input order, using DataFusion's grouped accumulators.
    pub fn fresh_values(&self, indices: &[usize], groups: usize) -> Result<Vec<ArrayRef>> {
        if self.key.len() != indices.len() || indices.iter().any(|&i| i >= groups) {
            streamling_user_bail!("invalid aggregate group indices");
        }
        self.functions
            .iter()
            .zip(&self.arguments)
            .map(|(f, args)| {
                let mut acc = f.create_groups_accumulator()?;
                acc.update_batch(args, indices, None, groups)?;
                Ok(acc.evaluate(EmitTo::All)?)
            })
            .collect()
    }
}
