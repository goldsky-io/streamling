//! `AnalyzerRule` that settles the decimal_arb columns of a plan, from its sources up.
//!
//! The scale of a decimal_arb lives in field metadata, and many of DataFusion's nodes declare
//! their type without it: `CASE`, subscripts, constructors of lists and structs, `UNNEST`. The
//! rewrites of [`DecimalArbExprRewrite`] and [`DecimalArbContainers`] declare it, but the plan
//! above was made, and its schemas computed, before they ran. An expression over the column of a
//! derived table or a CTE saw plain `LargeBinary`: `x[1]` over `SELECT make_array(v) AS x` wrote
//! the bytes of the encoding to the sink.
//!
//! So each node is rewritten once those below it are, against the schemas they have then, and its
//! own schema is computed again. A rewritten expression is coerced on the way: what merges
//! containers looks at the casts, and the next expression up at the type. The rule runs ahead of
//! DataFusion's type coercion, which rejects a decimal_arb next to other numbers, and which then
//! finds little left to do here. A plan without decimal_arb is not touched.

use super::decimal_arb_builtin_shim::DecimalArbBuiltinShim;
use super::decimal_arb_containers::DecimalArbContainers;
use super::decimal_arb_ops::check_operands;
use super::decimal_arb_predicate_optimizer::DecimalArbExprRewrite;
use super::decimal_arb_scale_unify::DecimalArbScaleUnifyRule;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRewriter};
use datafusion::common::{DFSchema, ExprSchema};
use datafusion::error::Result;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::{FunctionRewrite, NamePreserver};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Union};
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion::optimizer::{Analyzer, AnalyzerRule};
use std::sync::Arc;

#[derive(Debug)]
pub struct DecimalArbAnalyzer {
    expressions: DecimalArbExprRewrite,
    containers: DecimalArbContainers,
    scales: DecimalArbScaleUnifyRule,
}

impl DecimalArbAnalyzer {
    /// `scales` is the rule for the joins, which knows how to bring columns to one scale.
    pub fn new(scales: DecimalArbScaleUnifyRule) -> Self {
        Self {
            expressions: DecimalArbExprRewrite::new(),
            containers: DecimalArbContainers::new(),
            scales,
        }
    }

    /// The analyzer rules of a session: this one, then DataFusion's.
    pub fn ahead_of_default(self) -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
        let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![Arc::new(self)];
        rules.extend(Analyzer::new().rules);
        rules
    }

    /// Rewrite `expr`, whose arguments are.
    fn settle_expr(
        &self,
        expr: Expr,
        schema: &DFSchema,
        config: &ConfigOptions,
    ) -> Result<Transformed<Expr>> {
        let expr = match expr {
            // A correlated subquery keeps the field that the column had when it was planned.
            Expr::OuterReferenceColumn(field, column) => {
                let field = schema.field_from_column(&column).cloned().unwrap_or(field);
                Expr::OuterReferenceColumn(field, column)
            }
            expr => expr,
        };
        let rewritten = self.expressions.rewrite(expr, schema, config)?;
        if let Expr::ScalarFunction(ScalarFunction { func, args }) = &rewritten.data {
            let args = args
                .iter()
                .map(|arg| Ok(arg.to_field(schema)?.1))
                .collect::<Result<Vec<_>>>()?;
            check_operands(func.name(), &args)?;
            DecimalArbBuiltinShim::check(func, &args)?;
        }
        let coerced = TypeCoercionRewriter::new(schema).f_up(rewritten.data)?;
        let unified = self.containers.unify_values(coerced.data, schema)?;
        Ok(Transformed::new_transformed(
            unified.data,
            rewritten.transformed || unified.transformed,
        ))
    }

    /// Bring the columns of `union` to the type that all branches can have.
    fn settle_union(
        &self,
        union: Union,
        config: &ConfigOptions,
    ) -> Result<Transformed<LogicalPlan>> {
        // The types of the branches may not be those that the union was planned with.
        let union = Union::try_new_with_loose_types(union.inputs)?;
        // Coercion gives every branch the schema of the union, whatever it holds.
        let union = TypeCoercionRewriter::coerce_union(union)?
            .map_children(|branch| Ok(Transformed::no(branch.recompute_schema()?)))?;
        union
            .transform_data(|plan| self.containers.unify_union(plan))?
            .transform_data(|plan| self.scales.unify_union(plan, config))
    }

    /// Settle `plan`, a subquery of a plan with the columns of `outer`, or one with none.
    // A union is as deep as it has branches. This grows the stack, as in DataFusion's own walks.
    #[recursive::recursive]
    fn settle(
        &self,
        plan: LogicalPlan,
        outer: &DFSchema,
        config: &ConfigOptions,
    ) -> Result<Transformed<LogicalPlan>> {
        let below = plan.map_children(|input| self.settle(input, outer, config))?;
        let mut schema = merge_schema(&below.data.inputs());
        if let LogicalPlan::TableScan(scan) = &below.data {
            let source = scan.source.schema();
            schema.merge(&DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &source,
            )?);
        }
        schema.merge(outer);
        let below = below.transform_data(|plan| {
            plan.map_subqueries(|subquery| self.settle(subquery, &schema, config))
        })?;

        let names = NamePreserver::new(&below.data);
        let mut rewritten = false;
        let plan = below.data.clone().map_expressions(|expr| {
            let name = names.save(&expr);
            let expr = expr.transform_up(|expr| self.settle_expr(expr, &schema, config))?;
            rewritten |= expr.transformed;
            Ok(expr.update_data(|expr| name.restore(expr)))
        })?;
        let plan = match plan.data {
            LogicalPlan::Union(union) => {
                let union = self.settle_union(union, config)?;
                rewritten |= union.transformed;
                union.data
            }
            plan => plan,
        };
        let changed = below.transformed || rewritten;
        let plan = if changed {
            plan.recompute_schema()?
        } else {
            below.data
        };
        let mut plan = match plan {
            LogicalPlan::Unnest(unnest) => self.scales.restamp_unnest(unnest)?,
            plan => Transformed::no(plan),
        };
        plan.transformed |= changed;
        Ok(plan)
    }
}

impl AnalyzerRule for DecimalArbAnalyzer {
    fn name(&self) -> &str {
        "decimal_arb_analyzer"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(self.settle(plan, &DFSchema::empty(), config)?.data)
    }
}
