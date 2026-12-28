//! `AnalyzerRule` that keeps the scale of the decimal_arb values inside lists, structs and maps
//! where several of those become one: the branches of a `UNION`, the values of a `CASE`, the
//! arguments of `coalesce` or `make_array`.
//!
//! Type coercion casts them to one type. Where they differ, if only in whether a child can be
//! NULL, it may build that type from bare data types: the decimals inside lost their metadata, and
//! a sink wrote raw bytes. Or it takes the type of one of them. A cast relabels what a container
//! holds without rescaling it, so `5` next to a column of scale 3 came out as `0.005`.
//!
//! Runs right after type coercion (it is appended), while the casts are where coercion put them:
//! the optimizer folds, merges and moves them. Decimals that are columns themselves are unified
//! by [`super::decimal_arb_scale_unify`].

use super::decimal_arb_ops::{DecimalArbRestampFunc, common_precision_scale, container_fields};
use super::decimal_arb_scale_unify::replace_columns;
use crate::types::decimal_arb::DecimalArbType;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, ScalarUDF, Union};
use datafusion::optimizer::AnalyzerRule;
use std::sync::Arc;

#[derive(Debug)]
pub struct DecimalArbContainers {
    restamp: ScalarUDF,
}

impl Default for DecimalArbContainers {
    fn default() -> Self {
        Self::new()
    }
}

fn field_of(expr: &Expr, schema: &DFSchema) -> Option<FieldRef> {
    Some(expr.to_field(schema).ok()?.1)
}

/// `expr` before type coercion cast it.
fn uncast(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => uncast(&alias.expr),
        Expr::Cast(cast) => &cast.expr,
        expr => expr,
    }
}

/// The values that `expr` makes one value or one list of.
fn merged_values(expr: &mut Expr) -> Vec<&mut Expr> {
    match expr {
        Expr::Case(case) => case
            .when_then_expr
            .iter_mut()
            .map(|(_, then)| then.as_mut())
            .chain(case.else_expr.as_deref_mut())
            .collect(),
        Expr::ScalarFunction(function) => match function.func.name() {
            "coalesce" | "nvl" | "nullif" | "greatest" | "least" | "make_array" => {
                function.args.iter_mut().collect()
            }
            "nvl2" => function.args.iter_mut().skip(1).collect(),
            _ => vec![],
        },
        _ => vec![],
    }
}

/// The lists, before they were cast, whose elements `expr` makes one list of. Its arguments stay
/// as coercion left them: some of these functions declare a type without the metadata of theirs.
fn merged_lists(expr: &Expr, schema: &DFSchema) -> Option<Vec<FieldRef>> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    let element = match function.func.name() {
        "array_concat" | "array_union" | "array_intersect" | "array_except" => None,
        "array_append" => Some(1),
        "array_prepend" => Some(0),
        _ => return None,
    };
    let lists = function.args.iter().enumerate().map(|(i, arg)| {
        let field = field_of(uncast(arg), schema)?;
        Some(if Some(i) == element {
            Arc::new(Field::new("", DataType::List(field), true))
        } else {
            field
        })
    });
    lists.collect()
}

/// `field`, which `origins` were cast to, with the decimal_arb metadata of what they hold. `None`
/// if they hold decimals of several scales, or something else next to decimals. Bytes next to
/// decimals may be decimals that lost their metadata: with `keep_bytes`, coercion decided.
fn with_decimals_of(
    field: &FieldRef,
    origins: &[&FieldRef],
    keep_bytes: bool,
) -> Result<Option<FieldRef>> {
    if field.data_type() == &DataType::LargeBinary {
        let are_bytes = |origin: &&FieldRef| {
            origin.data_type() == &DataType::LargeBinary
                && !DecimalArbType::is_decimal_arb_field(origin)
        };
        if keep_bytes && origins.iter().any(are_bytes) {
            return Ok(Some(Arc::clone(field)));
        }
        let decimals: Vec<_> = origins
            .iter()
            .filter_map(|origin| {
                let decimal = DecimalArbType::precision_scale_from_field(origin)?;
                Some((decimal, origin.metadata()))
            })
            .collect();
        let Some(&((_, scale), first)) = decimals.first() else {
            return Ok(Some(Arc::clone(field)));
        };
        let nulls = origins.iter().filter(|o| o.data_type().is_null()).count();
        if decimals.len() + nulls != origins.len() || decimals.iter().any(|((_, s), _)| *s != scale)
        {
            return Ok(None);
        }
        let metadata = if decimals.iter().all(|(_, metadata)| *metadata == first) {
            first.clone()
        } else {
            let decimals: Vec<_> = decimals.iter().map(|(decimal, _)| *decimal).collect();
            let (precision, scale) = common_precision_scale(&decimals)?;
            let field = DecimalArbType::field("", precision, scale, true)?;
            field.metadata().clone()
        };
        return Ok(Some(Arc::new(
            field.as_ref().clone().with_metadata(metadata),
        )));
    }
    let mut fields = Vec::new();
    for (i, child) in container_fields(field.data_type()).iter().enumerate() {
        // A cast pairs the fields of structs by name, or else by position.
        let origins: Vec<&FieldRef> = origins
            .iter()
            .filter_map(|origin| {
                let fields = container_fields(origin.data_type());
                let named = fields.iter().find(|field| field.name() == child.name());
                named.or_else(|| fields.get(i))
            })
            .collect();
        let Some(child) = with_decimals_of(child, &origins, keep_bytes)? else {
            return Ok(None);
        };
        fields.push(child);
    }
    let data_type = match (field.data_type(), fields.as_slice()) {
        (DataType::Struct(_), _) => DataType::Struct(fields.into()),
        (DataType::List(_), [item]) => DataType::List(Arc::clone(item)),
        (DataType::LargeList(_), [item]) => DataType::LargeList(Arc::clone(item)),
        (DataType::FixedSizeList(_, n), [item]) => DataType::FixedSizeList(Arc::clone(item), *n),
        (DataType::Map(_, sorted), [entries]) => DataType::Map(Arc::clone(entries), *sorted),
        _ => return Ok(Some(Arc::clone(field))),
    };
    let field = field.as_ref().clone().with_data_type(data_type);
    Ok(Some(Arc::new(field)))
}

/// The template that `decimal_arb_restamp` gives `values` one type with, if they don't have it.
/// `origins` are the values before they were cast.
fn template_of(
    values: &[FieldRef],
    origins: &[FieldRef],
    keep_bytes: bool,
    what: impl FnOnce() -> String,
) -> Result<Option<Expr>> {
    let Some(value) = values.first() else {
        return Ok(None);
    };
    let one_type = |v: &FieldRef| v.data_type().equals_datatype(value.data_type());
    if container_fields(value.data_type()).is_empty() || !values.iter().all(one_type) {
        return Ok(None);
    }
    let origins: Vec<_> = origins.iter().collect();
    let Some(unified) = with_decimals_of(value, &origins, keep_bytes)? else {
        return Err(DataFusionError::Plan(format!(
            "decimal_arb: {} hold decimals of several scales, or another type next to decimals, \
             and some of them would be misread; cast what they hold to one DECIMAL(p, s)",
            what()
        )));
    };
    if values.iter().all(|v| v.data_type() == unified.data_type()) {
        return Ok(None);
    }
    let template = ScalarValue::try_new_null(unified.data_type())?;
    Ok(Some(Expr::Literal(template, None)))
}

impl DecimalArbContainers {
    pub fn new() -> Self {
        Self {
            restamp: ScalarUDF::from(DecimalArbRestampFunc::new()),
        }
    }

    fn unify_values(&self, mut expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        if let Some(lists) = merged_lists(&expr, schema) {
            let Some(list) = field_of(&expr, schema) else {
                return Ok(Transformed::no(expr));
            };
            let what = || format!("the lists of `{expr}`");
            return Ok(match template_of(&[list], &lists, true, what)? {
                Some(template) => Transformed::yes(self.restamp.call(vec![expr, template])),
                None => Transformed::no(expr),
            });
        }
        let values = merged_values(&mut expr);
        let types: Option<Vec<_>> = values.iter().map(|v| field_of(v, schema)).collect();
        let origins: Option<Vec<_>> = values.iter().map(|v| field_of(uncast(v), schema)).collect();
        let (Some(types), Some(origins)) = (types, origins) else {
            return Ok(Transformed::no(expr));
        };
        let what = || {
            let values: Vec<_> = values.iter().map(|v| format!("`{}`", uncast(v))).collect();
            format!("the values {}", values.join(" and "))
        };
        let Some(template) = template_of(&types, &origins, true, what)? else {
            return Ok(Transformed::no(expr));
        };
        for value in values {
            let args = vec![std::mem::take(value), template.clone()];
            *value = self.restamp.call(args);
        }
        Ok(Transformed::yes(expr))
    }

    fn unify_union(&self, union: Union) -> Result<Transformed<LogicalPlan>> {
        let mut templates = Vec::with_capacity(union.schema.fields().len());
        for (i, field) in union.schema.fields().iter().enumerate() {
            let branches = union.inputs.iter();
            let values: Vec<_> = branches
                .clone()
                .map(|branch| Arc::clone(&branch.schema().fields()[i]))
                .collect();
            let origins = branches
                .map(|branch| match branch.as_ref() {
                    LogicalPlan::Projection(p) => {
                        Ok(uncast(&p.expr[i]).to_field(p.input.schema())?.1)
                    }
                    branch => Ok(Arc::clone(&branch.schema().fields()[i])),
                })
                .collect::<Result<Vec<_>>>()?;
            let what = || format!("the branches of UNION column '{}'", field.name());
            templates.push(template_of(&values, &origins, false, what)?);
        }
        if templates.iter().all(Option::is_none) {
            return Ok(Transformed::no(LogicalPlan::Union(union)));
        }
        let restamp = |i: usize, _: &Field, column: Expr| {
            let template = templates[i].clone()?;
            Some(self.restamp.call(vec![column, template]))
        };
        let union = replace_columns(union, restamp)?;
        Ok(Transformed::yes(LogicalPlan::Union(union)))
    }

    fn unify(&self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Union(union) = plan {
            return self.unify_union(union);
        }
        let schema = merge_schema(&plan.inputs());
        // The names of the output columns stay.
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let name = names.save(&expr);
            Ok(expr
                .transform_up(|expr| self.unify_values(expr, &schema))?
                .update_data(|expr| name.restore(expr)))
        })
    }
}

impl AnalyzerRule for DecimalArbContainers {
    fn name(&self) -> &str {
        "decimal_arb_containers"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let mut changed = false;
        let plan = plan.transform_up_with_subqueries(|plan| {
            // What reads a changed plan sees its new types.
            let plan = if changed {
                plan.recompute_schema()?
            } else {
                plan
            };
            let plan = self.unify(plan)?;
            changed |= plan.transformed;
            if plan.transformed {
                plan.map_data(LogicalPlan::recompute_schema)
            } else {
                Ok(Transformed::new(
                    plan.data,
                    changed,
                    TreeNodeRecursion::Continue,
                ))
            }
        })?;
        Ok(plan.data)
    }
}
