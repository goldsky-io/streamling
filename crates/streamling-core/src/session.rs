use crate::dynamic_table::DynamicTableRegistry;
use crate::error::ResultExt;
use crate::functions::StreamlingFunctions;
use crate::operators::planner::StreamlingQueryPlanner;
use crate::operators::scan_sharing::SharedSourceRegistry;
use crate::operators::wrapping::{inputs_through_nodes, optimize_node_input};
use crate::optimizer::StreamlingPhysicalOptimizerRules;
use crate::table::TableRegistry;
use crate::types::bigint_sql_preprocessor::{preprocess_bigint_predicate, preprocess_bigint_sql};
use crate::utils::batch_accumulator::DEFAULT_MAX_BATCH_BYTES;
use crate::{streamling_err, streamling_user_err};
use arrow::datatypes::SchemaRef;
use datafusion::catalog::empty::EmptyTable;
use datafusion::catalog::memory::MemorySchemaProvider;
use datafusion::catalog::{SchemaProvider, Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    Column, DFSchema, DFSchemaRef, config::ConfigExtension, extensions_options,
};
use datafusion::datasource::provider_as_source;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateDefaults;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{FunctionRegistry, SessionState, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::lit;
use datafusion::logical_expr::planner::ExprPlanner;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, cast, col};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::ExprWithAlias as SQLExprWithAlias;
use std::collections::HashSet;
use std::sync::Arc;
use streamling_common::functions::decimal_arb_aggregates::{
    DecimalArbArrayAggUdaf, DecimalArbAvgUdaf, DecimalArbExtremeUdaf, DecimalArbSumUdaf,
};
use streamling_common::functions::decimal_arb_coercion::DecimalArbExprPlanner;
use streamling_common::functions::decimal_arb_ops::{
    DecimalArbStripMetaFunc, DecimalArbWithMetaFunc,
};
use streamling_common::functions::decimal_arb_predicate_optimizer::DecimalArbExprRewrite;
use streamling_common::functions::decimal_arb_scale_unify::DecimalArbScaleUnifyRule;
use streamling_common::functions::decimal_arb_sort_optimizer::DecimalArbSortRewriteRule;
use streamling_common::types::decimal_arb::DecimalArbType;
use streamling_flink_compat::{register_json_functions, register_string_aliases};

pub static DEFAULT_CATALOG_NAME: &str = "default";
pub static DEFAULT_SCHEMA_NAME: &str = "default";

/// Expression planners for a streamling session: the decimal_arb planner
/// first, then DataFusion's defaults.
fn decimal_arb_expr_planners() -> Vec<Arc<dyn ExprPlanner>> {
    let mut planners: Vec<Arc<dyn ExprPlanner>> = vec![Arc::new(DecimalArbExprPlanner::new())];
    planners.extend(SessionStateDefaults::default_expr_planners());
    planners
}

/// Compiles `expr` over `schema` for a side output of a source.
/// `SessionState::create_physical_expr` only coerces types, and some functions, such as
/// `arrow_cast`, fail if invoked before `simplify_functions` rewrites them.
pub fn create_side_output_expr(
    session_state: &SessionState,
    expr: Expr,
    schema: &DFSchema,
) -> Result<Arc<dyn PhysicalExpr>> {
    let context = simplify_context(session_state, Arc::new(schema.clone()));
    let expr = ExprSimplifier::new(context.clone()).coerce(expr, schema)?;
    session_state.create_physical_expr(simplify_functions(expr, &context)?, schema)
}

pub(crate) fn simplify_context(
    session_state: &SessionState,
    schema: DFSchemaRef,
) -> SimplifyContext {
    SimplifyContext::builder()
        .with_schema(schema)
        .with_config_options(Arc::clone(session_state.config_options()))
        .with_query_execution_start_time(session_state.execution_props().query_execution_start_time)
        .build()
}

/// SessionManager is a thin wrapper around a DataFusion SessionContext that provides
/// catalog DDL methods and other functionality.
/// A clone of a SessionManager is a shallow copy of a SessionContext with the same session id and state.
#[derive(Clone)]
pub struct SessionManager {
    ctx: SessionContext,
    tables: TableRegistry,
}

#[derive(Clone, Copy)]
pub enum SubqueryHandling {
    Recurse,
    Return,
}

extensions_options! {
    pub struct StreamlingConfig {
        pub internal_buffer_size: usize, default = 10
        pub max_batch_bytes: usize, default = DEFAULT_MAX_BATCH_BYTES
    }
}

impl StreamlingConfig {
    pub fn new(internal_buffer_size: usize) -> Self {
        Self {
            internal_buffer_size,
            ..Self::default()
        }
    }
}

impl ConfigExtension for StreamlingConfig {
    const PREFIX: &'static str = "streamling";
}

/// Helper function to get StreamlingConfig from SessionState
pub fn get_streamling_config(session_state: &SessionState) -> Result<&StreamlingConfig> {
    session_state
        .config()
        .options()
        .extensions
        .get::<StreamlingConfig>()
        .ok_or_else(|| streamling_err!("StreamlingConfig not found in session state").into())
}

/// Helper function to get StreamlingConfig from a Session trait object
pub fn get_streamling_config_from_session(session: &dyn Session) -> Result<&StreamlingConfig> {
    let session_state = session
        .as_any()
        .downcast_ref::<SessionState>()
        .ok_or_else(|| {
            DataFusionError::from(streamling_err!(
                "cannot downcast Session to SessionState: unsupported Session type"
            ))
        })?;
    get_streamling_config(session_state)
}

/// Byte limit for rebatched batches in this task's session.
pub fn max_batch_bytes(context: &TaskContext) -> usize {
    context
        .session_config()
        .options()
        .extensions
        .get::<StreamlingConfig>()
        .map_or(DEFAULT_MAX_BATCH_BYTES, |config| config.max_batch_bytes)
}

impl SessionManager {
    /// Sets the byte limit every rebatch in this session applies to a batch.
    pub fn with_max_batch_bytes(self, max_batch_bytes: usize) -> Self {
        if let Some(config) = self
            .ctx
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .extensions
            .get_mut::<StreamlingConfig>()
        {
            config.max_batch_bytes = max_batch_bytes;
        }
        self
    }

    pub fn new(
        batch_size: u64,
        internal_buffer_size: u32,
        dynamic_table_registry: DynamicTableRegistry,
        max_declared_parallelism: usize,
    ) -> Result<Self> {
        Self::new_inner(
            batch_size,
            internal_buffer_size,
            dynamic_table_registry,
            max_declared_parallelism,
            true,
        )
    }

    fn new_inner(
        batch_size: u64,
        internal_buffer_size: u32,
        dynamic_table_registry: DynamicTableRegistry,
        max_declared_parallelism: usize,
        include_plugin_udfs: bool,
    ) -> Result<Self> {
        // DataFusion defaults `target_partitions` to the CPU count. A pipeline
        // that declares more parallelism than that must still get the streams it
        // asked for, or the same YAML would behave differently per machine, so
        // the ceiling is raised to whatever the topology declares.
        let target_partitions = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .max(max_declared_parallelism)
            .max(1);

        let config = SessionConfig::new()
            .with_target_partitions(target_partitions)
            .set_bool("datafusion.catalog.information_schema", true)
            .set_bool("datafusion.catalog.create_default_catalog_and_schema", true)
            // this increases e2e latency and can keep intermediate results in memory indefinitely, so we disable it
            .set_bool("datafusion.execution.coalesce_batches", false)
            // DataFusion 54's ExtractLeafExpressions rule rewrites plans by
            // pulling leaf expressions (struct/map field access) into
            // extraction projections aliased `__datafusion_extracted_N`, with
            // recovery projections meant to hide the extra columns again. Our
            // user-defined extension nodes (Wrapper/Rebatch/MultiSink/...)
            // capture their schema when built, and the rule's alias counter is
            // not stable across re-optimization, so with the rule enabled
            // plans that contain such extension nodes fail in three ways:
            //   - "Extension planner for Wrapper ... created an ExecutionPlan
            //     with mismatched schema" (the logical schema carries one set
            //     of `__datafusion_extracted_N` names, physical planning
            //     regenerates different ones) — a hard planning error,
            //   - extraction columns leaking past the recovery projection
            //     into sinks ("number of columns(N+1) must match number of
            //     fields(N)" when building the sink batch),
            //   - `arrow-schema` index-out-of-bounds panic in `Schema::field`
            //     (the leaked phantom column reaching an unchecked index).
            // Disable the rule to keep pre-54 planning semantics for
            // streaming plans built around extension nodes.
            .set_bool(
                "datafusion.optimizer.enable_leaf_expression_pushdown",
                false,
            )
            .set_u64("datafusion.execution.batch_size", batch_size)
            .set_str(
                "datafusion.catalog.default_catalog",
                crate::session::DEFAULT_CATALOG_NAME,
            )
            .set_str(
                "datafusion.catalog.default_schema",
                crate::session::DEFAULT_SCHEMA_NAME,
            )
            // Convert Utf8View/BinaryView to LargeUtf8/LargeBinary for compatibility with sinks like ClickHouse
            // This is used when we convert to arrow ipc for export as well as any other output conversion
            // directly using datafusion.
            .set_bool("datafusion.optimizer.expand_views_at_output", true)
            // Recurse into subdirectories when listing files. DataFusion defaults this
            // to `true` (ignore subdirs), which makes the file source skip nested
            // folders; Used by the file source
            .set_bool(
                "datafusion.execution.listing_table_ignore_subdirectory",
                false,
            )
            .with_option_extension(StreamlingConfig::new(internal_buffer_size as usize))
            .with_extension(Arc::new(SharedSourceRegistry::default()));

        let runtime = Arc::new(RuntimeEnv::default());

        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_query_planner(Arc::new(StreamlingQueryPlanner::new()))
            // The decimal_arb ExprPlanner goes ahead of DataFusion's own so
            // its array-literal hook is reached (planners are consulted in
            // order and the first to plan wins); it also auto-binds native
            // +/-/*/`/`%/=/!=/</<=/>/`>=` to the decimal_arb ScalarUDFs when
            // an operand is decimal_arb.
            .with_expr_planners(decimal_arb_expr_planners())
            .with_physical_optimizer_rules(StreamlingPhysicalOptimizerRules::rules())
            // Rewrite ORDER BY decimal_arb_col -> ORDER BY
            // decimal_arb_to_sort_key(...) so DataFusion's bytewise
            // sort over the canonical encoding produces correct
            // numeric ordering across signs.
            .with_optimizer_rule(Arc::new(DecimalArbSortRewriteRule::new()))
            // Bring decimal_arb columns to one scale where DataFusion matches
            // rows on raw bytes: UNION branches and JOIN keys (incl. the
            // semi/anti joins `IN (SELECT …)` decorrelates into).
            .with_optimizer_rule(Arc::new(DecimalArbScaleUnifyRule::new()))
            .build();

        let mut ctx = SessionContext::new_with_state(state);

        register_json_functions(&ctx)?;
        register_string_aliases(&ctx)?;

        let tables = TableRegistry::default();
        for udf in StreamlingFunctions::functions(dynamic_table_registry, tables.clone()) {
            // This can override a built-in function with the same name
            ctx.register_udf(udf);
        }

        // Register decimal_arb aggregate UDAFs (override built-in
        // sum/min/max/avg for decimal_arb input columns): register_udaf
        // overrides the built-in for that name.
        ctx.register_udaf(DecimalArbSumUdaf::into_udaf());
        ctx.register_udaf(DecimalArbExtremeUdaf::min_udaf());
        ctx.register_udaf(DecimalArbExtremeUdaf::max_udaf());
        ctx.register_udaf(DecimalArbAvgUdaf::into_udaf());
        // array_agg keeps the built-in's collection but declares the element
        // metadata, so the list is a list of decimals rather than of bytes.
        ctx.register_udaf(DecimalArbArrayAggUdaf::into_udaf());
        // Rewrite `BETWEEN` / `IN` over decimal_arb into the decimal_arb
        // comparison UDFs (F1b). Registered as a FunctionRewrite so it runs in
        // the analyzer *before* TypeCoercion — which would otherwise fail to
        // reconcile LargeBinary against the Int64 bounds before any optimizer
        // rule could rewrite the Between/InList node.
        ctx.register_function_rewrite(Arc::new(DecimalArbExprRewrite::new()))?;

        if include_plugin_udfs {
            crate::plugin::udf::register_plugin_udfs(&ctx);
        }

        Ok(SessionManager { ctx, tables })
    }

    /// Returns the set of lowercased DataFusion and Streamling built-in SQL
    /// function names and aliases (excluding plugin-registered UDFs).
    pub(crate) fn builtin_sql_function_names() -> Result<HashSet<String>> {
        let sm = Self::new_inner(1024, 10, DynamicTableRegistry::new(), 1, false)?;
        let state = sm.ctx.state();
        let mut names = HashSet::new();
        for (name, udf) in state.scalar_functions() {
            names.insert(name.to_ascii_lowercase());
            for alias in udf.aliases() {
                names.insert(alias.to_ascii_lowercase());
            }
        }
        for (name, udaf) in state.aggregate_functions() {
            names.insert(name.to_ascii_lowercase());
            for alias in udaf.aliases() {
                names.insert(alias.to_ascii_lowercase());
            }
        }
        for (name, udwf) in state.window_functions() {
            names.insert(name.to_ascii_lowercase());
            for alias in udwf.aliases() {
                names.insert(alias.to_ascii_lowercase());
            }
        }
        for (name, hof) in state.higher_order_functions() {
            names.insert(name.to_ascii_lowercase());
            for alias in hof.aliases() {
                names.insert(alias.to_ascii_lowercase());
            }
        }
        Ok(names)
    }

    /// Registers a table with the given name and provider in the default catalog and the default OR custom schema.
    /// table_name can be in the format "schema.table" or just "table".
    pub fn register_table(
        &self,
        full_table_name: &str,
        table_provider: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        let (schema_name, table_name) = Self::extract_schema_and_table_names(full_table_name);

        let schema = self.register_or_get_schema(schema_name)?;

        schema.register_table(table_name.to_string(), table_provider)
    }

    /// Creates a logical plan given the provided SQL statement IF it's supported by Streamling.
    pub async fn create_supported_logical_plan(
        &self,
        sql: String,
    ) -> Result<(LogicalPlan, String)> {
        self.create_supported_logical_plan_with_identifier_case(sql, false)
            .await
    }

    /// [`Self::create_supported_logical_plan`] with the SQL transform's
    /// `preserve_identifier_case` option: when true, unquoted identifiers keep
    /// their case and resolve case-sensitively, as in Flink SQL. Function names
    /// are matched case-insensitively either way.
    pub async fn create_supported_logical_plan_with_identifier_case(
        &self,
        sql: String,
        preserve_identifier_case: bool,
    ) -> Result<(LogicalPlan, String)> {
        // Pre-process SQL for bigint (casts + binary ops)
        let processed_sql_bigint = preprocess_bigint_sql(&self.ctx, &sql).await?;
        let mut state = self.ctx.state();
        if preserve_identifier_case {
            state
                .config_mut()
                .options_mut()
                .sql_parser
                .enable_ident_normalization = false;
        }
        let logical_plan = state.create_logical_plan(&processed_sql_bigint).await?;

        // Ensure _gs_op transparently propagates through SQL projections
        let logical_plan = Self::append_gs_op_to_projection_if_missing(logical_plan);

        let logical_plan = self.declare_resolved_fields(logical_plan)?;

        Self::validate_plan_and_extract_source_name(&logical_plan, SubqueryHandling::Recurse)
            .map(|name| (logical_plan, name))
    }

    /// Make the schema a transform is declared with match the schema it produces.
    ///
    /// DataFusion derives the output field of a `CASE` over decimal_arb as a bare `LargeBinary`.
    /// The analyzer restores the decimal metadata with `decimal_arb_with_meta`, but the plan
    /// returned here is the unanalyzed one: a pipeline registers each SQL transform as a view over
    /// it, and the extension nodes around it capture its schema. Everything planned downstream
    /// then reads the column as raw bytes: `CAST(v AS VARCHAR)` decodes the encoding as UTF-8,
    /// `v + 1` does not plan, and a sink treats the column as binary.
    ///
    /// Resolve the plan the way execution will. For every output column that comes out as a
    /// decimal_arb different from what was declared, put the same `decimal_arb_with_meta` relabel
    /// on top of the declared plan. It passes the bytes through untouched, so it only changes the
    /// declared field. Likewise, a column declared with decimal_arb metadata it does not produce
    /// (a cast of decimal_arb to `BIGINT`, `DOUBLE`, `DECIMAL(p, s)` or `TEXT`) gets the metadata
    /// dropped with `decimal_arb_strip_meta`.
    ///
    /// Any other column declared with a type it isn't produced with gets a cast to the produced
    /// type. A UNION is declared with its first input's types, while execution coerces each
    /// column to a type every input converts to: `Utf8` and `Utf8View` inputs give `Utf8View`.
    /// The cast matches the column execution already produces, so it changes only the declared
    /// field. A plan that needs no relabelling is returned as is.
    fn declare_resolved_fields(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        // A plan that cannot be resolved fails later with its usual context, not from here.
        let Ok(resolved) = optimize_node_input(&self.ctx.state(), &plan) else {
            return Ok(plan);
        };
        let declared = plan.schema();
        if declared.fields().len() != resolved.schema().fields().len() {
            return Ok(plan);
        }

        let with_meta = Arc::new(ScalarUDF::from(DecimalArbWithMetaFunc::new()));
        let strip_meta = Arc::new(ScalarUDF::from(DecimalArbStripMetaFunc::new()));
        let mut relabelled = false;
        let exprs: Vec<Expr> = declared
            .iter()
            .zip(resolved.schema().fields())
            .map(|((qualifier, declared_field), resolved_field)| {
                let column = Expr::Column(Column::new(qualifier.cloned(), declared_field.name()));
                let Some((precision, scale)) =
                    DecimalArbType::precision_scale_from_field(resolved_field)
                else {
                    // A cast of decimal_arb to a number or to text is declared with its
                    // operand's decimal_arb metadata (DataFusion copies a cast operand's
                    // metadata, and a UNION keeps the keys its non-empty inputs agree on); the
                    // lowered cast produces none. Drop it from the declared field, or a reader
                    // of the metadata alone would take an `Int64` or a `Utf8` for a
                    // decimal_arb. Only the `LargeBinary` storage can carry the metadata.
                    let strips_meta = declared_field.data_type()
                        != &arrow::datatypes::DataType::LargeBinary
                        && DecimalArbType::without_decimal_arb_metadata(declared_field.metadata())
                            .is_some();
                    let casts = declared_field.data_type() != resolved_field.data_type();
                    if !strips_meta && !casts {
                        return column;
                    }
                    relabelled = true;
                    let mut expr = column;
                    if strips_meta {
                        expr = strip_meta.call(vec![expr]);
                    }
                    if casts {
                        expr = cast(expr, resolved_field.data_type().clone());
                    }
                    return expr.alias_qualified(qualifier.cloned(), declared_field.name());
                };
                let hint = DecimalArbType::native_int_kind_from_field(resolved_field)
                    .filter(|_| scale == 0);
                if DecimalArbType::precision_scale_from_field(declared_field)
                    == Some((precision, scale))
                    && DecimalArbType::native_int_kind_from_field(declared_field) == hint
                {
                    return column;
                }
                relabelled = true;
                let mut args = vec![column, lit(i64::from(precision)), lit(i64::from(scale))];
                if let Some(kind) = hint {
                    args.push(lit(kind.as_str()));
                }
                with_meta
                    .call(args)
                    .alias_qualified(qualifier.cloned(), declared_field.name())
            })
            .collect();

        if !relabelled {
            return Ok(plan);
        }
        // Keep the plan as it was if the relabelling projection cannot be built (for instance
        // duplicate output names): the declared schema is then as wrong as before, not worse.
        match LogicalPlanBuilder::from(plan.clone())
            .project(exprs)
            .and_then(|builder| builder.build())
        {
            Ok(relabelled) => Ok(relabelled),
            Err(_) => Ok(plan),
        }
    }

    /// Same as create_supported_logical_plan, but without validation. It doesn't return the source name.
    pub async fn create_logical_plan(&self, sql: String) -> Result<LogicalPlan> {
        // Pre-process SQL for bigint (casts + binary ops)
        let processed_sql_bigint = preprocess_bigint_sql(&self.ctx, &sql).await?;
        self.ctx
            .state()
            .create_logical_plan(&processed_sql_bigint)
            .await
    }

    pub fn validate_plan_and_extract_source_name(
        plan: &LogicalPlan,
        subquery_handling: SubqueryHandling,
    ) -> Result<String> {
        match plan {
            // TODO: add support for more plan types
            LogicalPlan::TableScan(scan) => Ok(scan.table_name.to_string()),
            LogicalPlan::Projection(projection) => Self::validate_plan_and_extract_source_name(
                projection.input.as_ref(),
                subquery_handling,
            ),
            LogicalPlan::Filter(filter) => Self::validate_plan_and_extract_source_name(
                filter.input.as_ref(),
                subquery_handling,
            ),
            LogicalPlan::SubqueryAlias(subquery) => match subquery_handling {
                SubqueryHandling::Recurse => Self::validate_plan_and_extract_source_name(
                    subquery.input.as_ref(),
                    subquery_handling,
                ),
                // This can be used to extract the transform name (not the underlying source name)
                SubqueryHandling::Return => Ok(String::from(subquery.alias.table())),
            },
            LogicalPlan::Unnest(unnest) => Self::validate_plan_and_extract_source_name(
                unnest.input.as_ref(),
                subquery_handling,
            ),
            LogicalPlan::Union(union) => {
                // XXX(jeffling): currently we only support one input,
                // but we should support multiple inputs
                Self::validate_plan_and_extract_source_name(
                    union.inputs[0].as_ref(),
                    subquery_handling,
                )
            }
            LogicalPlan::Extension(extension) => {
                let name = extension.node.name();
                match name {
                    "WrappingNode" | "Checkpointable" | "Plugin" | "TableOutput" => {
                        Self::validate_plan_and_extract_source_name(
                            inputs_through_nodes(plan)[0],
                            subquery_handling,
                        )
                    }
                    _ => Err(streamling_user_err!("unsupported extension: {}", name).into()),
                }
            }
            _ => Err(streamling_user_err!("unsupported plan: {}", plan.display()).into()),
        }
    }

    /// Extract expressions from a SQL query. Only Projection and Filter are supported.
    /// Returns a tuple of (projection expressions, optional filter expression)
    pub fn extract_expressions_from_sql_query(
        plan: &LogicalPlan,
    ) -> Result<(Vec<Expr>, Option<Expr>)> {
        match plan {
            LogicalPlan::Projection(projection) => {
                let exprs = projection.expr.clone();
                // Unwrap common wrapper nodes to find an optional Filter or base scan
                let mut current = projection.input.as_ref();
                let filter_expr: Option<Expr> = loop {
                    match current {
                        LogicalPlan::Filter(filter) => break Some(filter.predicate.clone()),
                        LogicalPlan::TableScan(_) => break None,
                        LogicalPlan::SubqueryAlias(alias) => {
                            current = alias.input.as_ref();
                        }
                        // Treat Extension as a valid base (e.g., custom table provider)
                        LogicalPlan::Extension(_) => break None,
                        _ => return Err(unsupported_query().into()),
                    }
                };
                Ok((exprs, filter_expr))
            }
            LogicalPlan::Filter(filter) => {
                let filter_expr = filter.predicate.clone();
                Ok((vec![], Some(filter_expr)))
            }
            // Allow top-level wrappers by delegating to their inputs
            LogicalPlan::SubqueryAlias(alias) => {
                Self::extract_expressions_from_sql_query(alias.input.as_ref())
            }
            _ => Err(unsupported_query().into()),
        }
    }

    /// Who shares the scans of this pipeline. [`Self::plan_pipeline`] decides it.
    pub fn scan_sharing(&self) -> SharedSourceRegistry {
        let state = self.ctx.state_ref();
        let registry = state
            .read()
            .config()
            .get_extension::<SharedSourceRegistry>();
        registry.as_deref().cloned().unwrap_or_default()
    }

    /// The physical plans of `queries`, each with the context to run it in, and
    /// with the nodes shared that several of them read. They are to be all queries
    /// of the pipeline, by what they feed: a scan waits for its readers in them.
    pub async fn plan_pipeline(
        &self,
        queries: &[(String, LogicalPlan)],
    ) -> crate::error::Result<Vec<(Arc<dyn ExecutionPlan>, Arc<TaskContext>)>> {
        let scan_sharing = self.scan_sharing();
        loop {
            let mut plans = Vec::with_capacity(queries.len());
            for (name, query) in queries {
                let df = self.new_df(query.clone());
                let context = Arc::new(df.task_ctx());
                let plan = df.create_physical_plan().await;
                let plan = plan.streamling_with_context(|| {
                    format!("failed to plan {name}: the query plan would fail at runtime")
                })?;
                plans.push((plan, context));
            }
            if scan_sharing.settle(plans.iter().map(|(plan, _)| plan)) {
                return Ok(plans);
            }
        }
    }

    pub fn new_df(&self, plan: LogicalPlan) -> DataFrame {
        DataFrame::new(self.ctx.state(), plan)
    }

    /// Recursively rewrite a plan to transparently propagate `_gs_op` through
    /// projections and across unions. For projections that omit `_gs_op` while
    /// the child still has it, append it. For unions, ensure all inputs carry
    /// `_gs_op` consistently by projecting it into inputs that dropped it.
    fn append_gs_op_to_projection_if_missing(plan: LogicalPlan) -> LogicalPlan {
        match plan {
            LogicalPlan::Projection(proj) => {
                // First, rewrite the child
                let rewritten_child =
                    Self::append_gs_op_to_projection_if_missing(proj.input.as_ref().clone());

                let child_has_gs_op = rewritten_child
                    .schema()
                    .field_with_unqualified_name(crate::data::COLUMN_NAME_OP)
                    .is_ok();

                // Try to rebuild the same projection over the rewritten child
                let mut exprs = proj.expr.clone();
                let base_projection = LogicalPlanBuilder::from(rewritten_child.clone())
                    .project(exprs.clone())
                    .and_then(|b| b.build());

                match base_projection {
                    Ok(built) => {
                        // If child has `_gs_op` but this projection still doesn't, append it
                        let this_has_gs_op = built
                            .schema()
                            .field_with_unqualified_name(crate::data::COLUMN_NAME_OP)
                            .is_ok();
                        if child_has_gs_op && !this_has_gs_op {
                            exprs.push(col(crate::data::COLUMN_NAME_OP));
                            LogicalPlanBuilder::from(rewritten_child)
                                .project(exprs)
                                .and_then(|b| b.build())
                                .unwrap_or(built)
                        } else {
                            built
                        }
                    }
                    Err(_) => {
                        // Fallback to original plan on any rebuild error
                        LogicalPlan::Projection(proj)
                    }
                }
            }
            LogicalPlan::Union(union) => {
                // Recursively rewrite all inputs first
                let mut new_inputs: Vec<LogicalPlan> = union
                    .inputs
                    .iter()
                    .map(|p| Self::append_gs_op_to_projection_if_missing(p.as_ref().clone()))
                    .collect();

                // If any input has `_gs_op`, align all inputs to include it
                let any_has_gs_op = new_inputs.iter().any(|p| {
                    p.schema()
                        .field_with_unqualified_name(crate::data::COLUMN_NAME_OP)
                        .is_ok()
                });

                if any_has_gs_op {
                    for input in &mut new_inputs {
                        let has_gs_op = input
                            .schema()
                            .field_with_unqualified_name(crate::data::COLUMN_NAME_OP)
                            .is_ok();
                        if !has_gs_op {
                            // Project all existing fields plus a default `_gs_op` column.
                            // Use a default of 'i' (Insert) to keep semantics consistent
                            // with stream ingestion defaults when op is unknown.
                            // `col(name)` would lowercase an unquoted mixed-case name.
                            let mut exprs = input
                                .schema()
                                .fields()
                                .iter()
                                .map(|f| Expr::Column(Column::from_name(f.name())))
                                .collect::<Vec<_>>();
                            exprs.push(
                                lit(ScalarValue::Utf8(Some(
                                    crate::data::RowKind::Insert.to_str(),
                                )))
                                .alias(crate::data::COLUMN_NAME_OP),
                            );

                            if let Ok(built) = LogicalPlanBuilder::from(input.clone())
                                .project(exprs)
                                .and_then(|b| b.build())
                            {
                                *input = built;
                            }
                        }
                    }
                }

                // Rebuild the Union with the possibly-updated inputs by chaining unions
                if new_inputs.is_empty() {
                    return LogicalPlan::Union(union);
                }
                let mut iter = new_inputs.into_iter();
                let first = iter.next().unwrap();
                let mut builder = LogicalPlanBuilder::from(first);
                for next in iter {
                    match builder.union(next) {
                        Ok(b) => builder = b,
                        Err(_) => return LogicalPlan::Union(union),
                    }
                }
                builder.build().unwrap_or(LogicalPlan::Union(union))
            }
            // Single-input nodes we care less about for `_gs_op` logic. Just recurse.
            LogicalPlan::Filter(filter) => {
                let rewritten_child =
                    Self::append_gs_op_to_projection_if_missing(filter.input.as_ref().clone());
                LogicalPlanBuilder::from(rewritten_child)
                    .filter(filter.predicate.clone())
                    .and_then(|b| b.build())
                    .unwrap_or(LogicalPlan::Filter(filter))
            }
            // For other node types (including SubqueryAlias/Unnest), keep as-is.
            // Default: return the plan unchanged
            other => other,
        }
    }

    pub fn session_state(&self) -> datafusion::execution::SessionState {
        self.ctx.state().clone()
    }

    pub fn session_context(&self) -> SessionContext {
        self.ctx.clone()
    }

    /// The `table` and `table_agg` transforms lookups can read.
    pub fn tables(&self) -> &TableRegistry {
        &self.tables
    }

    /// Plans a source's `filter` over the rows of `schema` with the SQL
    /// rewrites and analyzer rules a SQL transform's `WHERE` goes through, so a
    /// filter that plans there plans here.
    pub fn plan_source_filter(
        &self,
        filter: &str,
        schema: &SchemaRef,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let state = self.ctx.state();
        let predicate =
            Self::source_filter_expr(&state, filter, schema).map_err(|e| match e.find_root() {
                DataFusionError::SQL(..) | DataFusionError::SchemaError(..) => {
                    streamling_user_err!("invalid source filter `{filter}`: {e}").into()
                }
                _ => e,
            })?;

        // Function rewrites must run before type coercion, as in the analyzer;
        // `SessionState::create_physical_expr` runs them after.
        let input = provider_as_source(Arc::new(EmptyTable::new(Arc::clone(schema))));
        let plan = LogicalPlanBuilder::scan(SOURCE_FILTER_INPUT, input, None)?
            .filter(predicate)?
            .build()?;
        let LogicalPlan::Filter(filter) =
            state
                .analyzer()
                .execute_and_check(plan, state.config_options(), |_, _| {})?
        else {
            return Err(streamling_err!("analyzed source filter is not a filter plan").into());
        };
        let input_schema = filter.input.schema();
        let context = simplify_context(&state, Arc::clone(input_schema));
        let predicate = simplify_functions(filter.predicate, &context)?;
        create_physical_expr(&predicate, input_schema, state.execution_props())
    }

    fn source_filter_expr(state: &SessionState, filter: &str, schema: &SchemaRef) -> Result<Expr> {
        let dialect = state.config_options().sql_parser.dialect;
        let parsed = state.sql_to_expr_with_alias(filter, &dialect)?;
        let rewritten = SQLExprWithAlias {
            expr: preprocess_bigint_predicate(&parsed.expr, schema)?,
            alias: parsed.alias,
        };
        let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
        state.create_logical_expr_from_sql_expr(rewritten, &df_schema)
    }

    /// Registers a schema with the given name in the default catalog (or returns it if it already exists).
    fn register_or_get_schema(&self, schema_name: &str) -> Result<Arc<dyn SchemaProvider>> {
        let catalog = self.ctx.catalog(DEFAULT_CATALOG_NAME).ok_or_else(|| {
            DataFusionError::from(streamling_err!(
                "default catalog '{}' is not available",
                DEFAULT_CATALOG_NAME
            ))
        })?;

        if let Some(schema) = catalog.schema(schema_name) {
            return Ok(schema);
        }

        catalog
            .register_schema(schema_name, Arc::new(MemorySchemaProvider::new()))
            .map_err(|err| {
                DataFusionError::from(streamling_err!(
                    "failed to register schema '{}': {}",
                    schema_name,
                    err
                ))
            })?;

        catalog.schema(schema_name).ok_or_else(|| {
            DataFusionError::from(streamling_err!(
                "schema '{}' was not found after registration",
                schema_name
            ))
        })
    }

    /// Extracts the schema and table names from a fully qualified table name.
    pub fn extract_schema_and_table_names(full_table_name: &str) -> (&str, &str) {
        match full_table_name.find(".") {
            Some(idx) => (&full_table_name[..idx], &full_table_name[idx + 1..]),
            None => (DEFAULT_SCHEMA_NAME, full_table_name),
        }
    }
}

fn unsupported_query() -> crate::error::StreamlingError {
    streamling_user_err!("only Projection and Filter SQL queries are supported")
}

/// Rewrites every function call to the form its `simplify` gives. Some
/// functions (`coalesce`, `nvl2`, `arrow_cast`) execute only in that form.
///
/// The full `ExprSimplifier` is not used: in DataFusion 54 it unwraps casts
/// that round or truncate, so `CAST(amount AS DECIMAL(10, 0)) = 4` becomes
/// `amount = 4.00` and no longer selects 3.99.
fn simplify_functions(expr: Expr, context: &SimplifyContext) -> Result<Expr> {
    expr.transform_up(|expr| match expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            match func.simplify(args, context)? {
                ExprSimplifyResult::Original(args) => {
                    Ok(Transformed::no(Expr::ScalarFunction(ScalarFunction {
                        func,
                        args,
                    })))
                }
                ExprSimplifyResult::Simplified(expr) => {
                    Ok(Transformed::yes(simplify_functions(expr, context)?))
                }
            }
        }
        expr => Ok(Transformed::no(expr)),
    })
    .map(|transformed| transformed.data)
}

/// The table a source filter is planned against in
/// [`SessionManager::plan_source_filter`].
const SOURCE_FILTER_INPUT: &str = "__streamling_source_filter_input";

// TODO: more test coverage
#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};

    mod plan_pipeline {
        use super::*;
        use crate::operators::wrapping::WrappingSourceTableProvider;
        use arrow::array::ArrayRef;
        use datafusion::datasource::MemTable;
        use datafusion::physical_plan::{collect, displayable};
        use futures::future::try_join_all;
        use std::time::Duration;

        type Plans = Vec<(Arc<dyn ExecutionPlan>, Arc<TaskContext>)>;

        /// A session with the source `src`, which has the ids 1 to 3.
        fn session(shares_scans: bool) -> SessionManager {
            let session = SessionManager::new(1024, 10, DynamicTableRegistry::new(), 1).unwrap();
            let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
            let rows = RecordBatch::try_from_iter([("id", Arc::clone(&ids)), ("num", ids)]);
            let rows = rows.unwrap();
            let table = MemTable::try_new(rows.schema(), vec![vec![rows]]).unwrap();
            let sharing = shares_scans.then(|| session.scan_sharing());
            let source = WrappingSourceTableProvider::new(
                Arc::new(table),
                "app::src".to_string(),
                sharing,
                None,
            );
            session.register_table("src", Arc::new(source)).unwrap();
            session
        }

        async fn plans(session: SessionManager, queries: &[&str]) -> Plans {
            let mut plans = Vec::new();
            for query in queries {
                // Not through `create_logical_plan`, which refuses a join.
                let plan = session.ctx.state().create_logical_plan(query).await;
                plans.push((query.to_string(), plan.unwrap()));
            }
            session.plan_pipeline(&plans).await.unwrap()
        }

        /// How many rows each of `plans` yields.
        async fn rows_of(plans: Plans) -> Vec<usize> {
            let runs = plans
                .into_iter()
                .map(|(plan, context)| collect(plan, context));
            let run = tokio::time::timeout(Duration::from_secs(10), try_join_all(runs));
            let results = run.await.expect("every reader must be counted").unwrap();
            let rows = |batches: &Vec<RecordBatch>| -> usize {
                batches.iter().map(RecordBatch::num_rows).sum()
            };
            results.iter().map(rows).collect()
        }

        fn shared_scans(plan: &Arc<dyn ExecutionPlan>) -> usize {
            let plan = displayable(plan.as_ref()).indent(true).to_string();
            plan.matches("BroadcastingExec").count()
        }

        #[tokio::test]
        async fn both_sides_of_a_self_join_read_one_scan() {
            let queries = [
                "SELECT a.id, b.id AS other FROM src a JOIN src b ON a.id > b.id",
                "SELECT id FROM src",
                "SELECT id FROM src WHERE false",
            ];
            let plans = plans(session(true), &queries).await;
            let scans: Vec<usize> = plans.iter().map(|(plan, _)| shared_scans(plan)).collect();
            assert_eq!(scans, [2, 1, 0]);
            assert_eq!(rows_of(plans).await, [3, 3, 0]);
        }

        /// The final plans can have fewer readers than the ones that decided
        /// what is shared.
        #[tokio::test]
        async fn a_shared_scan_waits_for_the_readers_that_are_left() {
            let (one, none) = ("SELECT id FROM src", "SELECT id FROM src WHERE false");
            for (query, rows) in [(one, 3), (none, 0)] {
                let session = session(true);
                session.scan_sharing().mark_shared("app::src");
                let plans = plans(session, &[query]).await;
                assert_eq!(shared_scans(&plans[0].0), usize::from(rows > 0));
                assert_eq!(rows_of(plans).await, [rows]);
            }
        }

        #[tokio::test]
        async fn the_only_reader_of_a_source_is_planned_as_without_sharing() {
            let query = "SELECT id FROM src WHERE id > 1 UNION ALL SELECT id FROM src WHERE false";
            let mut displayed = Vec::new();
            for shares_scans in [true, false] {
                let plans = plans(session(shares_scans), &[query]).await;
                let plan = &plans[0].0;
                assert_eq!(shared_scans(plan), 0);
                displayed.push(displayable(plan.as_ref()).indent(true).to_string());
            }
            assert_eq!(displayed[0], displayed[1]);
        }
    }

    mod identifier_case {
        use super::*;
        use datafusion::datasource::MemTable;

        fn session() -> SessionManager {
            let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
            let table = |fields: Vec<Field>| {
                Arc::new(MemTable::try_new(Arc::new(Schema::new(fields)), vec![vec![]]).unwrap())
            };
            sm.register_table(
                "src",
                table(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("amount", DataType::Int64, false),
                    Field::new("blockNumber", DataType::Int64, false),
                    Field::new(crate::data::COLUMN_NAME_OP, DataType::Utf8, false),
                ]),
            )
            .unwrap();
            sm.register_table(
                "no_op",
                table(vec![Field::new("id", DataType::Int64, false)]),
            )
            .unwrap();
            sm
        }

        async fn columns(sql: &str, preserve_identifier_case: bool) -> Result<Vec<String>> {
            let (plan, _) = session()
                .create_supported_logical_plan_with_identifier_case(
                    sql.to_string(),
                    preserve_identifier_case,
                )
                .await?;
            Ok(plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect())
        }

        #[tokio::test]
        async fn an_unquoted_alias_keeps_its_case_only_with_the_option() {
            let sql = "SELECT id, CAST(1 AS BIGINT) AS camelCase FROM src";
            assert_eq!(
                columns(sql, false).await.unwrap(),
                ["id", "camelcase", "_gs_op"]
            );
            assert_eq!(
                columns(sql, true).await.unwrap(),
                ["id", "camelCase", "_gs_op"]
            );
        }

        #[tokio::test]
        async fn a_quoted_alias_keeps_its_case_either_way() {
            let sql = r#"SELECT id AS "camelCase" FROM src"#;
            for preserve in [false, true] {
                assert_eq!(
                    columns(sql, preserve).await.unwrap(),
                    ["camelCase", "_gs_op"]
                );
            }
        }

        #[tokio::test]
        async fn column_references_resolve_case_sensitively_with_the_option() {
            // A lower-case source field resolves as written.
            assert_eq!(
                columns("SELECT amount FROM src", true).await.unwrap(),
                ["amount", "_gs_op"]
            );
            // A mixed-case source field needs no quotes, as in Flink SQL.
            assert_eq!(
                columns("SELECT blockNumber FROM src", true).await.unwrap(),
                ["blockNumber", "_gs_op"]
            );
            assert!(columns("SELECT blockNumber FROM src", false).await.is_err());
            // A reference in another case no longer matches, as in Flink SQL.
            assert_eq!(
                columns("SELECT Amount FROM src", false).await.unwrap(),
                ["amount", "_gs_op"]
            );
            assert!(columns("SELECT Amount FROM src", true).await.is_err());
        }

        #[tokio::test]
        async fn function_names_stay_case_insensitive_with_the_option() {
            assert_eq!(
                columns("SELECT UPPER(CAST(id AS VARCHAR)) AS v FROM src", true)
                    .await
                    .unwrap(),
                ["v", "_gs_op"]
            );
        }

        /// The `_gs_op` a UNION branch lacks is projected over the branch's
        /// columns by name, which must keep a mixed-case name.
        #[tokio::test]
        async fn a_union_branch_without_gs_op_gets_it_beside_a_mixed_case_column() {
            let sql = "SELECT id AS camelCase FROM src UNION ALL SELECT id AS camelCase FROM no_op";
            assert_eq!(columns(sql, true).await.unwrap(), ["camelCase", "_gs_op"]);
        }
    }

    mod source_filter {
        use super::*;
        use crate::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType};
        use arrow::array::{Array, BooleanArray, Decimal128Array, Int32Array, StringArray};
        use datafusion::datasource::MemTable;

        fn session() -> SessionManager {
            SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap()
        }

        /// The token columns a subgraph entity CDC topic carries: decimal_arb
        /// `total_supply` / `price` beside native int, string and decimal ones.
        fn tokens() -> RecordBatch {
            let decimal_arb = |name: &str, values: [Option<&str>; 4]| {
                let mut builder = DecimalArbArrayBuilder::with_capacity(4, name, 100, 18).unwrap();
                for value in values {
                    match value {
                        Some(value) => builder.append_str(value).unwrap(),
                        None => builder.append_null(),
                    }
                }
                Arc::new(builder.finish().into_inner().0)
            };
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("kind", DataType::Utf8, false),
                Field::new("name", DataType::Utf8, true),
                Field::new("decimals", DataType::Int32, false),
                Field::new("amount", DataType::Decimal128(38, 2), false),
                DecimalArbType::field("total_supply", 100, 18, false).unwrap(),
                DecimalArbType::field("price", 100, 18, true).unwrap(),
            ]));
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
                    Arc::new(StringArray::from(vec![
                        "Fungible",
                        "NonFungible",
                        "Fungible",
                        "Fungible",
                    ])),
                    Arc::new(StringArray::from(vec![
                        Some("Alpha"),
                        None,
                        Some("beta"),
                        Some("Gamma"),
                    ])),
                    Arc::new(Int32Array::from(vec![18, 0, 6, 8])),
                    Arc::new(
                        Decimal128Array::from(vec![100, 250, 0, 399])
                            .with_precision_and_scale(38, 2)
                            .unwrap(),
                    ),
                    decimal_arb(
                        "total_supply",
                        [Some("1000"), Some("0"), Some("1.5"), Some("2")],
                    ),
                    decimal_arb("price", [Some("2"), None, Some("1.5"), Some("3")]),
                ],
            )
            .unwrap()
        }

        fn selected_ids(batch: &RecordBatch, predicate: &dyn PhysicalExpr) -> Result<Vec<String>> {
            let mask = predicate.evaluate(batch)?.into_array(batch.num_rows())?;
            let mask = mask.as_any().downcast_ref::<BooleanArray>().unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            Ok((0..batch.num_rows())
                .filter(|&row| mask.is_valid(row) && mask.value(row))
                .map(|row| ids.value(row).to_string())
                .collect())
        }

        async fn sql_ids(batch: &RecordBatch, filter: &str) -> Vec<String> {
            let sm = session();
            let table = MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).unwrap();
            sm.register_table("tokens", Arc::new(table)).unwrap();
            let plan = sm
                .create_logical_plan(format!("SELECT id FROM tokens WHERE {filter}"))
                .await
                .unwrap_or_else(|e| panic!("{filter}: {e}"));
            let mut ids = Vec::new();
            for batch in sm.new_df(plan).collect().await.unwrap() {
                let column = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
                let column = column.as_any().downcast_ref::<StringArray>().unwrap();
                ids.extend(column.iter().flatten().map(str::to_string));
            }
            ids.sort();
            ids
        }

        /// Filters on decimal_arb columns that only plan after the SQL
        /// transform rewrites select the same rows as source filters as they
        /// do in a SQL `WHERE`.
        #[tokio::test]
        async fn decimal_arb_filters_select_the_rows_sql_selects() {
            let batch = tokens();
            let cases = [
                (
                    "CAST(total_supply AS DECIMAL(78, 0)) > 0",
                    vec!["a", "c", "d"],
                ),
                (
                    "TRY_CAST(decimals AS DECIMAL(80, 0)) > 0",
                    vec!["a", "c", "d"],
                ),
                ("decimals::DECIMAL(78,0) > 0", vec!["a", "c", "d"]),
                ("total_supply > 1.5", vec!["a", "d"]),
                ("price BETWEEN 1.5 AND 2.5", vec!["a", "c"]),
                ("total_supply IN (1.5, 2)", vec!["c", "d"]),
                ("total_supply * 1.5 > 0", vec!["a", "c", "d"]),
                (
                    "CASE WHEN decimals > 6 THEN total_supply ELSE 1.5 END > 1.5",
                    vec!["a", "d"],
                ),
                ("coalesce(name, 'none') = 'none'", vec!["b"]),
                ("arrow_cast(decimals, 'Int64') = 6", vec!["c"]),
                ("total_supply IN (0, 2)", vec!["b", "d"]),
            ];
            let mut failures = Vec::new();
            for (filter, expected) in cases {
                let source = session()
                    .plan_source_filter(filter, &batch.schema())
                    .and_then(|predicate| selected_ids(&batch, predicate.as_ref()));
                let sql = sql_ids(&batch, filter).await;
                match source {
                    Ok(source) if source == expected && sql == expected => {}
                    other => failures.push(format!(
                        "{filter}: source {other:?}, sql {sql:?}, expected {expected:?}"
                    )),
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        /// Filters that planned before select the same rows as planning the
        /// expression directly, and as a SQL `WHERE`.
        #[tokio::test]
        async fn filters_that_planned_before_are_unchanged() {
            let batch = tokens();
            let schema = batch.schema();
            let state = session().session_state();
            let df_schema = DFSchema::try_from(schema.as_ref().clone()).unwrap();
            let filters = [
                "decimals > 6",
                "decimals + 1 >= 7 AND decimals % 2 = 0",
                "kind = 'Fungible'",
                "kind <> 'NonFungible' -- comment",
                "id IN ('a', 'c')",
                "decimals NOT IN (0, 6)",
                "name IS NULL",
                "name IS NOT NULL AND price IS NULL",
                "name LIKE 'G%' OR name ILIKE 'b%'",
                "NOT (decimals = 0) AND (kind = 'Fungible' OR name IS NULL)",
                "upper(kind) = 'FUNGIBLE' AND length(id) = 1",
                "amount > 1.5",
                "amount BETWEEN 1 AND 3",
                "total_supply > 0",
                "price = 2",
                "price IS NULL OR total_supply >= 1000",
            ];
            let mut failures = Vec::new();
            for filter in filters {
                let before = match state
                    .create_logical_expr(filter, &df_schema)
                    .and_then(|expr| state.create_physical_expr(expr, &df_schema))
                {
                    Ok(before) => before,
                    Err(e) => {
                        failures.push(format!("{filter} planned before: {e}"));
                        continue;
                    }
                };
                let after = session()
                    .plan_source_filter(filter, &schema)
                    .unwrap_or_else(|e| panic!("{filter}: {e}"));
                let rows = (
                    selected_ids(&batch, before.as_ref()).unwrap(),
                    selected_ids(&batch, after.as_ref()).unwrap(),
                );
                let sql = sql_ids(&batch, filter).await;
                if rows.0 != rows.1 || rows.1 != sql {
                    failures.push(format!("{filter}: before, after {rows:?}, sql {sql:?}"));
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        /// A comparison over a cast that rounds or truncates selects the rows
        /// the cast value matches. DataFusion 54's simplifier would unwrap
        /// `CAST(amount AS DECIMAL(10, 0)) = 4` into `amount = 4.00` and drop
        /// 3.99.
        #[test]
        fn a_lossy_cast_comparison_selects_what_the_cast_matches() {
            let batch = tokens();
            let cases = [
                ("CAST(amount AS DECIMAL(10, 0)) = 4", vec!["d"]),
                ("CAST(amount AS DECIMAL(10, 1)) = 4.0", vec!["d"]),
                ("CAST(amount AS BIGINT) = 3", vec!["d"]),
                ("CAST(amount AS BIGINT) > 2", vec!["d"]),
                ("CAST(amount AS INT) IN (2, 3)", vec!["b", "d"]),
            ];
            let mut failures = Vec::new();
            for (filter, expected) in cases {
                let selected = session()
                    .plan_source_filter(filter, &batch.schema())
                    .and_then(|predicate| selected_ids(&batch, predicate.as_ref()));
                if !matches!(&selected, Ok(ids) if *ids == expected) {
                    failures.push(format!("{filter}: {selected:?}, expected {expected:?}"));
                }
            }
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        #[test]
        fn a_filter_the_user_mistyped_is_a_user_error() {
            for filter in ["amout > 0", "decimals >", "decimals > 0) OR (true"] {
                let err = session()
                    .plan_source_filter(filter, &tokens().schema())
                    .unwrap_err();
                let err = crate::error::StreamlingError::from(err);
                assert!(!err.is_internal(), "{filter}: {err}");
                assert!(err.to_string().contains(filter), "{filter}: {err}");
            }
        }

        #[test]
        fn an_aliased_filter_plans_its_expression() {
            let schema = tokens().schema();
            let predicate = session()
                .plan_source_filter("decimals > 0 AS positive", &schema)
                .unwrap();
            assert_eq!(
                selected_ids(&tokens(), predicate.as_ref()).unwrap(),
                ["a", "c", "d"]
            );
        }

        #[test]
        fn unparseable_filters_fail() {
            for filter in ["decimals >", "decimals > 0) OR (true", "EXISTS (SELECT 1)"] {
                assert!(
                    session()
                        .plan_source_filter(filter, &tokens().schema())
                        .is_err(),
                    "{filter}"
                );
            }
        }
    }

    /// Build a `t(id, amt decimal_arb(100,0), alt decimal_arb(100,0), flag)`
    /// MemTable: amt = [111, 222], alt = [999, 888], flag = [1, 0].
    fn register_decimal_arb_case_table(sm: &SessionManager) {
        use crate::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue};
        use arrow::array::StringArray;
        use datafusion::datasource::MemTable;
        use std::str::FromStr;

        let col = |vals: [&str; 2], name: &str| {
            let mut b = DecimalArbArrayBuilder::with_capacity(2, name, 100, 0).unwrap();
            for v in vals {
                b.append_value(&DecimalArbValue::from_str(v).unwrap())
                    .unwrap();
            }
            b.finish().into_inner().0
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            DecimalArbType::field("amt", 100, 0, true).unwrap(),
            DecimalArbType::field("alt", 100, 0, true).unwrap(),
            Field::new("flag", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(col(["111", "222"], "amt")),
                Arc::new(col(["999", "888"], "alt")),
                Arc::new(Int64Array::from(vec![1, 0])),
            ],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        sm.register_table("t", Arc::new(table)).unwrap();
    }

    #[test]
    fn max_batch_bytes_reaches_task_contexts() {
        let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        assert_eq!(max_batch_bytes(&sm.ctx.task_ctx()), DEFAULT_MAX_BATCH_BYTES);

        let sm = sm.with_max_batch_bytes(1024);
        assert_eq!(max_batch_bytes(&sm.ctx.task_ctx()), 1024);
    }

    /// `CASE` over `decimal_arb` branches plans, executes, and selects the right
    /// values through the full session — the decimal_arb `ExprPlanner` only
    /// rewrites binary ops, so this confirms CASE rides DataFusion's native
    /// coercion of the underlying `LargeBinary` without erroring. (Mirrors the
    /// "does not kill the stream" u256 CASE test retired with the u256 type.)
    #[tokio::test]
    async fn case_over_decimal_arb_plans_and_selects_correct_values() {
        use crate::types::decimal_arb::DecimalArbValue;
        use arrow::array::{Array, LargeBinaryArray};

        let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        register_decimal_arb_case_table(&sm);

        let sql = "SELECT id, CASE WHEN flag = 1 THEN amt ELSE alt END AS chosen FROM t";
        let plan = sm
            .create_logical_plan(sql.to_string())
            .await
            .expect("CASE over decimal_arb should plan");
        let batches = sm
            .new_df(plan)
            .collect()
            .await
            .expect("CASE over decimal_arb should execute");

        // row 0: flag=1 -> amt=111 ; row 1: flag=0 -> alt=888
        let col = batches[0]
            .column_by_name("chosen")
            .unwrap()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("decimal_arb storage is LargeBinary");
        let v0 = DecimalArbValue::from_canonical_bytes_at_scale(col.value(0), 0).unwrap();
        let v1 = DecimalArbValue::from_canonical_bytes_at_scale(col.value(1), 0).unwrap();
        assert_eq!(v0.to_canonical_string(), "111");
        assert_eq!(v1.to_canonical_string(), "888");
    }

    /// F2 FIXED: `CASE` over `decimal_arb` used to come back as a bare
    /// `LargeBinary` (extension metadata dropped), so a Postgres/ClickHouse sink
    /// treated it as raw BYTEA instead of `NUMERIC(p, s)`. The
    /// `DecimalArbExprRewrite` FunctionRewrite now re-stamps the metadata, so the
    /// `chosen` output is a proper decimal_arb field again.
    #[tokio::test]
    async fn case_over_decimal_arb_should_preserve_metadata() {
        use crate::types::decimal_arb::DecimalArbType;

        let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        register_decimal_arb_case_table(&sm);

        let sql = "SELECT id, CASE WHEN flag = 1 THEN amt ELSE alt END AS chosen FROM t";
        let plan = sm.create_logical_plan(sql.to_string()).await.unwrap();
        let batches = sm.new_df(plan).collect().await.unwrap();

        let field = batches[0]
            .schema()
            .field_with_name("chosen")
            .unwrap()
            .clone();
        assert!(
            DecimalArbType::is_decimal_arb_field(&field),
            "CASE output lost decimal_arb metadata: {field:?}"
        );
    }

    /// Register a single-column `t(amt decimal_arb(100,0))` MemTable from a list
    /// of textual decimal values (each canonicalized via `DecimalArbValue`).
    fn register_decimal_arb_values(sm: &SessionManager, table: &str, values: &[&str]) {
        use crate::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue};
        use datafusion::datasource::MemTable;
        use std::str::FromStr;

        let mut b = DecimalArbArrayBuilder::with_capacity(values.len(), "amt", 100, 0).unwrap();
        for v in values {
            b.append_value(&DecimalArbValue::from_str(v).unwrap())
                .unwrap();
        }
        let amt = b.finish().into_inner().0;
        let schema = Arc::new(Schema::new(vec![
            DecimalArbType::field("amt", 100, 0, true).unwrap(),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(amt)]).unwrap();
        let table_provider = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        sm.register_table(table, Arc::new(table_provider)).unwrap();
    }

    /// `GROUP BY` over `decimal_arb` groups by the canonical bytes. This verifies
    /// the equality assumption end-to-end: numerically-equal values written in
    /// different textual forms (`5` / `5.0` / `05`) collapse into ONE group, and
    /// `+0` / `-0` are the same group — i.e. grouping is numerically correct, not
    /// a silent byte-representation split.
    #[tokio::test]
    async fn group_by_decimal_arb_groups_numerically_equal_values() {
        use crate::types::decimal_arb::DecimalArbValue;
        use arrow::array::{Array, LargeBinaryArray};
        use std::collections::HashMap;

        let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        register_decimal_arb_values(&sm, "t", &["5", "5.0", "05", "-3", "-3", "0", "-0"]);

        let sql = "SELECT amt, COUNT(*) AS n FROM t GROUP BY amt";
        let plan = sm
            .create_logical_plan(sql.to_string())
            .await
            .expect("GROUP BY decimal_arb should plan");
        let batches = sm
            .new_df(plan)
            .collect()
            .await
            .expect("GROUP BY decimal_arb should execute");

        let mut counts: HashMap<String, i64> = HashMap::new();
        for batch in &batches {
            let amt = batch
                .column_by_name("amt")
                .unwrap()
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            let n = batch
                .column_by_name("n")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                let key = DecimalArbValue::from_canonical_bytes_at_scale(amt.value(i), 0)
                    .unwrap()
                    .to_canonical_string();
                *counts.entry(key).or_default() += n.value(i);
            }
        }

        assert_eq!(
            counts.len(),
            3,
            "exactly three distinct numeric groups expected: {counts:?}"
        );
        assert_eq!(
            counts.get("5"),
            Some(&3),
            "5 / 5.0 / 05 must collapse to one group of 3: {counts:?}"
        );
        assert_eq!(counts.get("-3"), Some(&2), "{counts:?}");
        assert_eq!(
            counts.get("0"),
            Some(&2),
            "+0 and -0 must be the same group: {counts:?}"
        );
    }

    /// `SELECT DISTINCT` over `decimal_arb` dedupes by numeric value, not textual
    /// form — the same byte-equality guarantee as GROUP BY.
    #[tokio::test]
    async fn distinct_decimal_arb_dedupes_numerically_equal_values() {
        use crate::types::decimal_arb::DecimalArbValue;
        use arrow::array::{Array, LargeBinaryArray};
        use std::collections::BTreeSet;

        let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        register_decimal_arb_values(&sm, "t", &["5", "5.0", "-3", "-3", "0", "-0", "7"]);

        let sql = "SELECT DISTINCT amt FROM t";
        let plan = sm
            .create_logical_plan(sql.to_string())
            .await
            .expect("DISTINCT decimal_arb should plan");
        let batches = sm
            .new_df(plan)
            .collect()
            .await
            .expect("DISTINCT decimal_arb should execute");

        let mut distinct: BTreeSet<String> = BTreeSet::new();
        for batch in &batches {
            let amt = batch
                .column_by_name("amt")
                .unwrap()
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                distinct.insert(
                    DecimalArbValue::from_canonical_bytes_at_scale(amt.value(i), 0)
                        .unwrap()
                        .to_canonical_string(),
                );
            }
        }

        let expected: BTreeSet<String> = ["5", "-3", "0", "7"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            distinct, expected,
            "DISTINCT must dedupe numerically-equal decimal_arb values"
        );
    }

    #[test]
    fn test_extract_schema_and_table_names() {
        assert_eq!(
            SessionManager::extract_schema_and_table_names("schema_a.table_b"),
            ("schema_a", "table_b")
        );
        assert_eq!(
            SessionManager::extract_schema_and_table_names("table_c"),
            (DEFAULT_SCHEMA_NAME, "table_c")
        );
    }

    /// Regression test (code-reviewer-pro: SUM/MIN/MAX/AVG UDAFs are
    /// registered under built-in names, so a pipeline calling SUM on a
    /// plain Int64/Float64 column must still resolve via the built-in
    /// aggregate — not error with a coerce-to-LargeBinary type mismatch.
    #[tokio::test]
    async fn builtin_aggregates_still_work_for_non_decimal_arb_columns() {
        let registry = DynamicTableRegistry::new();
        let sm = SessionManager::new(1024, 64, registry, 1).unwrap();
        let ctx = sm.session_context();

        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, false),
            Field::new("f", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4, 5])),
                Arc::new(Float64Array::from(vec![1.5_f64, 2.5, 3.5, 4.5, 5.5])),
            ],
        )
        .unwrap();
        ctx.register_batch("t", batch).unwrap();

        for (sql, expected_col, expected_val) in [
            ("SELECT SUM(i) AS s FROM t", "s", "15"),
            ("SELECT MIN(i) AS m FROM t", "m", "1"),
            ("SELECT MAX(i) AS m FROM t", "m", "5"),
            ("SELECT AVG(f) AS a FROM t", "a", "3.5"),
            // The `mean` alias for AVG is registered by DataFusion's built-in
            // and must be preserved through the wrapper's `aliases` delegation.
            ("SELECT MEAN(f) AS a FROM t", "a", "3.5"),
        ] {
            let df = ctx
                .sql(sql)
                .await
                .unwrap_or_else(|e| panic!("plan failed for `{sql}`: {e}"));
            let batches = df
                .collect()
                .await
                .unwrap_or_else(|e| panic!("collect failed for `{sql}`: {e}"));
            assert_eq!(
                batches.len(),
                1,
                "expected one output batch for `{sql}`, got {}",
                batches.len()
            );
            assert_eq!(batches[0].num_rows(), 1, "expected one row for `{sql}`");
            let col = batches[0]
                .column_by_name(expected_col)
                .unwrap_or_else(|| panic!("missing output column `{expected_col}` for `{sql}`"));
            let formatter = arrow::util::display::ArrayFormatter::try_new(
                col,
                &arrow::util::display::FormatOptions::default(),
            )
            .unwrap();
            assert_eq!(
                formatter.value(0).to_string(),
                expected_val,
                "wrong result for `{sql}`"
            );
        }
    }

    /// The SQL planner types a UNION's columns after its first input, while execution
    /// coerces them to a type every input converts to: here `Utf8` and `CAST(.. AS VARCHAR)`'s
    /// `Utf8View` give `Utf8View`, and `INT` and `BIGINT` give `BIGINT`. A transform must be
    /// declared with the latter, or a reader that trusts the declared schema, such as a
    /// table's side output or a sink that creates its columns from it, gets batches that don't
    /// match it.
    #[tokio::test]
    async fn union_is_declared_with_the_types_it_produces() {
        use arrow::array::StringArray;
        use datafusion::datasource::MemTable;

        let sm = SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a"]))])
                .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        sm.register_table("t", Arc::new(table)).unwrap();

        let sql = "SELECT name, CAST(1 AS INT) AS amount FROM t
                   UNION ALL
                   SELECT CAST(NULL AS VARCHAR) AS name, CAST(2 AS BIGINT) AS amount FROM t";
        let (plan, _) = sm.create_supported_logical_plan(sql.into()).await.unwrap();
        // Executed as a node inside a pipeline, not as the root whose view types are
        // expanded at output.
        let mut state = sm.session_state();
        state
            .config_mut()
            .options_mut()
            .optimizer
            .expand_views_at_output = false;
        let batches = DataFrame::new(state, plan.clone()).collect().await.unwrap();

        let types = |schema: &Schema| -> Vec<_> {
            let fields = schema.fields().iter();
            fields.map(|field| field.data_type().clone()).collect()
        };
        let expected = [DataType::Utf8View, DataType::Int64];
        assert_eq!(types(plan.schema().as_arrow()), expected);
        for batch in batches {
            assert_eq!(types(&batch.schema()), expected);
        }
    }

    async fn plan_over_test_table(sql: &str) -> LogicalPlan {
        let session_manager = SessionManager::new(1000, 10, DynamicTableRegistry::new(), 1)
            .expect("test session manager initialisation failed");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        session_manager
            .register_table(
                "test_table",
                Arc::new(datafusion::datasource::empty::EmptyTable::new(schema)),
            )
            .unwrap();
        session_manager
            .create_logical_plan(String::from(sql))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_extract_expressions_from_sql_query_simple_select() {
        let plan = plan_over_test_table("SELECT * FROM test_table").await;
        let result = SessionManager::extract_expressions_from_sql_query(&plan);

        assert!(result.is_ok(), "Should successfully parse simple SELECT *");
        let (projection_exprs, filter_expr) = result.unwrap();

        // For SELECT *, we expect wildcard expressions for each column
        assert!(
            !projection_exprs.is_empty(),
            "Should have projection expressions for SELECT *"
        );
        assert!(filter_expr.is_none(), "Should have no filter expression");
    }

    #[tokio::test]
    async fn test_extract_expressions_from_sql_query_projection() {
        let plan = plan_over_test_table("SELECT id, name FROM test_table").await;
        let result = SessionManager::extract_expressions_from_sql_query(&plan);

        assert!(result.is_ok(), "Should successfully parse projection query");
        let (projection_exprs, filter_expr) = result.unwrap();

        assert_eq!(
            projection_exprs.len(),
            2,
            "Should have 2 projection expressions"
        );
        assert!(filter_expr.is_none(), "Should have no filter expression");

        // Verify the expressions are column references
        match &projection_exprs[0] {
            Expr::Column(_) => (),
            _ => panic!("First expression should be a column reference"),
        }
        match &projection_exprs[1] {
            Expr::Column(_) => (),
            _ => panic!("Second expression should be a column reference"),
        }
    }

    #[tokio::test]
    async fn test_extract_expressions_from_sql_query_filter_only() {
        let plan = plan_over_test_table("SELECT * FROM test_table WHERE id > 10").await;
        let result = SessionManager::extract_expressions_from_sql_query(&plan);

        assert!(
            result.is_ok(),
            "Should successfully parse query with WHERE clause"
        );
        let (projection_exprs, filter_expr) = result.unwrap();

        assert!(
            !projection_exprs.is_empty(),
            "Should have projection expressions"
        );
        assert!(filter_expr.is_some(), "Should have filter expression");

        // Verify the filter expression is a binary expression
        let filter = filter_expr.unwrap();
        match filter {
            Expr::BinaryExpr(_) => (),
            _ => panic!("Filter expression should be a binary expression"),
        }
    }

    #[tokio::test]
    async fn test_extract_expressions_from_sql_query_projection_and_filter() {
        let plan = plan_over_test_table("SELECT id, name FROM test_table WHERE id > 10").await;
        let result = SessionManager::extract_expressions_from_sql_query(&plan);

        assert!(
            result.is_ok(),
            "Should successfully parse projection with WHERE clause"
        );
        let (projection_exprs, filter_expr) = result.unwrap();

        assert_eq!(
            projection_exprs.len(),
            2,
            "Should have 2 projection expressions"
        );
        assert!(filter_expr.is_some(), "Should have filter expression");

        // Verify the projection expressions are column references
        match &projection_exprs[0] {
            Expr::Column(_) => (),
            _ => panic!("First expression should be a column reference"),
        }
        match &projection_exprs[1] {
            Expr::Column(_) => (),
            _ => panic!("Second expression should be a column reference"),
        }

        // Verify the filter expression is a binary expression
        let filter = filter_expr.unwrap();
        match filter {
            Expr::BinaryExpr(_) => (),
            _ => panic!("Filter expression should be a binary expression"),
        }
    }

    #[tokio::test]
    async fn test_extract_expressions_from_sql_query_unsupported_query() {
        // Test an unsupported query type (GROUP BY)
        let plan = plan_over_test_table("SELECT COUNT(*) FROM test_table GROUP BY id").await;
        let result = SessionManager::extract_expressions_from_sql_query(&plan);

        assert!(result.is_err(), "Should fail for unsupported query types");
        let error_msg = result.unwrap_err().to_string();
        assert!(
            error_msg.contains("only Projection and Filter SQL queries are supported"),
            "Error should mention unsupported query type, got: {error_msg}"
        );
    }

    #[test]
    fn builtin_sql_function_names_includes_builtins_and_streamling_udfs() {
        let names = SessionManager::builtin_sql_function_names().unwrap();
        for expected in [
            "lower",
            "coalesce",
            "sum",
            "mean",
            "_gs_zip_arrays",
            "split_index",
        ] {
            assert!(
                names.contains(expected),
                "expected built-in SQL function `{expected}` to be tracked"
            );
        }
    }
}
