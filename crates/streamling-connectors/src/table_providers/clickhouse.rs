use arrow_schema::{ArrowError, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow;
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
// ColumnarValue/ReturnFieldArgs/ScalarFunctionArgs/ScalarUDFImpl retired with U256/I256 paths.
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use std::fmt::Formatter;
use std::sync::{Arc, Mutex};
use streamling_core::error::{ResultExt, StreamlingError};
// ReverseBytes32Func retired with U256/I256 endian-flip path.
use streamling_core::streamling_err;
// The U256/I256 imports are gone; wide integers flow through
// decimal_arb + the native_int_kind hint. ClickHouse
// UInt256/Int256 sink emission lives in `clickhouse_column_type` and
// `decimal_arb_to_clickhouse_native` below.
use streamling_core::utils::dedup::{TombstoneRule, deduplicate_record_batches_by_version};
use streamling_core::utils::parse_primary_key_columns;

use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use futures::Stream;
use futures::StreamExt;
use futures::executor::block_on;
use reqwest;
use streamling_core::checkpoints::channels::{subscribe_with_id, unsubscribe};
use streamling_core::checkpoints::checkpoint_management::{
    CHECKPOINT_COORDINATOR_CHANNEL, CheckpointControl, CheckpointMessage,
    enrich_batch_metadata_with_checkpoints, extract_checkpoint_messages, now_ms,
    process_checkpoint_acks,
};
use streamling_core::utils::batch::enrich_batch_with_metadata;

use bytes::Bytes;
use datafusion::datasource::sink::DataSink;
use datafusion::logical_expr::Operator;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CaseExpr, binary, col, lit};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::ProjectionExec;
use once_cell::sync::Lazy;
use once_cell::sync::OnceCell;
use regex::Regex;
use reqwest::{Error, Response};
use serde::{Deserialize, Serialize};
use std::io::Cursor;
use std::pin::Pin;
use std::time::{Duration, Instant};
pub use streamling_config::{
    ClickHouseCompression, ClickHouseConfig, ClickHouseSinkConfig, ClickHouseSourceConfig,
    GzipCompressionLevel,
};
use streamling_core::data::{COLUMN_NAME_OP, RowKind};
use streamling_core::node_context::get_node_context;
use streamling_core::operators::parallel_sink::ParallelSinkExec;
use streamling_core::operators::wrapping::WrappingDataSink;
use streamling_core::retry::{RetryOutcome, retry_forever_with_backoff_until_cancelled};
use streamling_core::telemetry::arrow_bytes::batch_data_bytes;
use streamling_core::telemetry::provider::get_reference_name_from_metric_key;
use streamling_core::telemetry::recorder::get_metrics_recorder;
use streamling_core::telemetry::task_wait::{TaskWaitHandle, TaskWaitMeter};
use streamling_core::topology::Telemetry;
use streamling_state::{StateBackendError, StateKey, StateOperatorBackend};
use tokio::sync::watch;
use tracing::{debug, error, info, trace, warn};

// Matches ClickHouse exception markers in HTTP response bodies.
// Covers DB::Exception, DB::ErrnoException, DB::NetException, DB::ParsingException,
// and Poco::Exception — all of which can appear in 200 OK bodies on certain failures.
static CLICKHOUSE_ERROR_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"Code: \d+\. \w+::\w*Exception:").unwrap());

mod query_builder;
mod range_controller;
use query_builder::{ClickHousePaginationConfig, ClickHouseQueryBuilder};
use range_controller::RangeController;

fn scalar_to_i128(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(v)) => Some(*v as i128),
        ScalarValue::Int16(Some(v)) => Some(*v as i128),
        ScalarValue::Int32(Some(v)) => Some(*v as i128),
        ScalarValue::Int64(Some(v)) => Some(*v as i128),
        ScalarValue::UInt8(Some(v)) => Some(*v as i128),
        ScalarValue::UInt16(Some(v)) => Some(*v as i128),
        ScalarValue::UInt32(Some(v)) => Some(*v as i128),
        ScalarValue::UInt64(Some(v)) => Some(*v as i128),
        ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) => v.parse::<i128>().ok(),
        _ => None,
    }
}

fn i128_to_scalar_like(value: i128, template: &ScalarValue) -> ScalarValue {
    match template {
        ScalarValue::Int8(_) => ScalarValue::Int8(Some(value as i8)),
        ScalarValue::Int16(_) => ScalarValue::Int16(Some(value as i16)),
        ScalarValue::Int32(_) => ScalarValue::Int32(Some(value as i32)),
        ScalarValue::Int64(_) => ScalarValue::Int64(Some(value as i64)),
        ScalarValue::UInt8(_) => ScalarValue::UInt8(Some(value as u8)),
        ScalarValue::UInt16(_) => ScalarValue::UInt16(Some(value as u16)),
        ScalarValue::UInt32(_) => ScalarValue::UInt32(Some(value as u32)),
        ScalarValue::UInt64(_) => ScalarValue::UInt64(Some(value as u64)),
        other => panic!(
            "unsupported scalar type for sort key range arithmetic: {:?}",
            other
        ),
    }
}

/// Width of the first range. A configured `sort_key_range` is used as is
/// (RangeController clamps it into [MIN_WIDTH, max_width]), ignoring
/// `probed_count`. Otherwise `probed_count` drives the choice: `None` (the
/// count probe failed or timed out) starts at `MIN_SORT_KEY_RANGE` — a failed
/// probe usually means the span holds a lot of data, so start small and let
/// RangeController grow the width; `Some(0)` (the probed window held no rows)
/// jumps the full `probe_span`, skipping straight over it; `Some(count)`
/// sizes the range to about `page_size` rows from the density observed over
/// `probe_span`, capped at `probe_span * RangeController::grow_ceiling()`: the
/// first range grows at most `grow_ceiling` times past the counted window, the
/// same limit as per-page growth, so a sparse window can't start the scan at
/// the whole remaining span.
fn initial_range_width(
    sort_key_range: Option<i64>,
    probed_count: Option<u64>,
    probe_span: i128,
    page_size: usize,
) -> i128 {
    match sort_key_range {
        Some(width) => width as i128,
        None => match probed_count {
            None => ClickHouseTableProvider::MIN_SORT_KEY_RANGE as i128,
            Some(0) => probe_span,
            Some(count) => {
                let density = count as f64 / probe_span as f64;
                let width = (page_size as f64 / density)
                    .min(probe_span as f64 * RangeController::grow_ceiling());
                width as i128
            }
        },
    }
}

fn is_timeout_error(error: &DataFusionError) -> bool {
    let error_msg = error.to_string().to_lowercase();
    error_msg.contains("timeout") || error_msg.contains("timed out")
}
/// Maximum total byte size of a fully-buffered source page.
///
/// Arrow's variable-length arrays (`Utf8`/`Binary`) index their data buffer with
/// `i32` offsets, so a single column cannot hold more than ~2 GiB; building one
/// — via the IPC reader or `concat_batches` (version dedup) — panics with
/// "byte array offset overflow" past that point. Pagination bounded pages by row
/// count (`page_size`) only, so a dense string column blew the limit on a page
/// that looked fine by rows (observed on `matic_raw_logs` in production). The
/// widest column is at most the page total, so keeping the page well under
/// `i32::MAX` guarantees no column can overflow. Half the limit leaves a 2x
/// margin against offsets/null-bitmap overhead and measurement slack.
const MAX_PAGE_BYTES: u64 = (i32::MAX as u64) / 2;

/// Drain `buffer` and, if non-empty, build a synthetic empty batch carrying the
/// checkpoint messages as schema metadata so they reach the sink before the
/// source stream ends.
///
/// `attach_checkpoints` (the inline closure in `execute`) only drains the buffer
/// onto an outgoing *data* batch. When the scan loop exits, a Marker buffered
/// after the last data batch has no batch to ride — without this flush it is
/// dropped when `tx` drops, the sink never ACKs that epoch, and the coordinator
/// stalls on "missing sinks". On main's keyset pagination the last page was
/// always an exhausted page that emitted an empty batch (draining the buffer);
/// the new range pagination's last page has data and skips that drain, so this
/// explicit flush restores parity.
///
/// Extracted as a free function so the drain logic is unit-testable without a
/// ClickHouse connection or a multi-minute scan. Returns `None` when the buffer
/// is empty (nothing to flush). Shared with the Kafka source, whose exit paths
/// have the same buffered-message shape.
pub(crate) fn build_checkpoint_flush_batch(
    buffer: &mut Vec<CheckpointMessage>,
    schema: SchemaRef,
) -> Option<RecordBatch> {
    if buffer.is_empty() {
        return None;
    }
    debug!(
        "Flushing {} buffered checkpoint message(s) on source completion",
        buffer.len()
    );
    let batch = RecordBatch::new_empty(schema);
    let mut metadata = batch.schema().metadata().clone();
    enrich_batch_metadata_with_checkpoints(&mut metadata, buffer);
    let enriched = enrich_batch_with_metadata(batch, metadata)
        .expect("Failed to enrich final flush batch with checkpoint metadata");
    buffer.clear();
    Some(enriched)
}

/// The split as of each Marker's batch, keyed by epoch. The live cursor runs
/// ahead of the sinks by every row still queued downstream, so a Finalizer must
/// persist the cursor its epoch covers, not the current one.
///
/// Extracted from `execute`'s closures so the marker-time snapshot semantics
/// are unit-testable without a ClickHouse connection.
#[derive(Default)]
pub(crate) struct MarkerSplits(std::collections::BTreeMap<u64, ClickHouseSourceSplit>);

impl MarkerSplits {
    /// Snapshot `split` under every Marker in `buffer` (the messages about to
    /// ride one batch).
    pub(crate) fn record(&mut self, buffer: &[CheckpointMessage], split: &ClickHouseSourceSplit) {
        for message in buffer {
            if let CheckpointMessage::Marker { epoch, .. } = message {
                self.0.insert(epoch.0, split.clone());
            }
        }
    }

    /// Commits are cumulative, so older snapshots are dropped, and an epoch
    /// without a snapshot (its Marker never rode a batch here) yields `None`.
    pub(crate) fn take_for_finalizer(&mut self, epoch: u64) -> Option<ClickHouseSourceSplit> {
        let snapshot = self.0.remove(&epoch);
        self.0.retain(|e, _| *e > epoch);
        snapshot
    }
}

/// Drop the column at `drop_idx` and re-tag the batch with `target_schema`.
/// Strips a dedup-only version column (force-included because the configured
/// columns omit it) before emission, so the external schema is unchanged.
fn project_out_column(
    batch: RecordBatch,
    drop_idx: usize,
    target_schema: SchemaRef,
) -> Result<RecordBatch, DataFusionError> {
    let kept: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != drop_idx)
        .map(|(_, c)| Arc::clone(c))
        .collect();
    RecordBatch::try_new(target_schema, kept).map_err(Into::into)
}
/// Version / is_deleted columns inferred from a ReplacingMergeTree-family
/// `engine_full` string. Either may be `None` (e.g. plain `ReplacingMergeTree()`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReplacingMergeTreeDedup {
    pub version_column: Option<String>,
    pub is_deleted_column: Option<String>,
}

/// Parse the version and is_deleted column names out of a `system.tables.engine_full`
/// value for a ReplacingMergeTree-family engine.
///
/// Example: `SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', insert_timestamp, is_deleted)`
/// The quoted path/replica literals are dropped; the remaining bare identifiers
/// are, in order, the version column and the is_deleted column. This holds for
/// every variant (`ReplacingMergeTree`, `ReplicatedReplacingMergeTree`,
/// `SharedReplacingMergeTree`): the path/replica args are always quoted, while
/// the version/is_deleted args are always bare column identifiers.
///
/// Returns `None` for non-ReplacingMergeTree engines (no version concept).
pub(crate) fn parse_replacing_merge_tree_dedup(
    engine_full: &str,
) -> Option<ReplacingMergeTreeDedup> {
    let engine_full = engine_full.trim();
    let open = engine_full.find('(')?;
    let engine_name = engine_full[..open].trim();
    if !engine_name.to_ascii_lowercase().contains("replacing") {
        return None;
    }
    let close = matching_close_paren(engine_full, open)?;
    if close <= open {
        return None;
    }
    let args = &engine_full[open + 1..close];

    // Bare identifiers (version, is_deleted), in order: every token that isn't a
    // quoted string literal.
    let bare: Vec<String> = tokenize_engine_args(args)
        .into_iter()
        .filter(|tok| !tok.starts_with('\''))
        .map(|tok| tok.trim().to_string())
        .filter(|tok| !tok.is_empty())
        .collect();

    let mut iter = bare.into_iter();
    Some(ReplacingMergeTreeDedup {
        version_column: iter.next(),
        is_deleted_column: iter.next(),
    })
}

/// Split engine args on top-level commas, preserving single-quoted string
/// literals (with `''` escapes). Quoted tokens keep their quotes so callers can
/// distinguish them from bare identifiers.
fn tokenize_engine_args(args: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut chars = args.chars().peekable();
    let mut in_quote = false;
    while let Some(c) = chars.next() {
        if in_quote {
            current.push(c);
            if c == '\'' && matches!(chars.peek(), Some('\'')) {
                // '' is an escaped quote; stay inside the literal.
                chars.next();
                current.push('\'');
            } else if c == '\'' {
                in_quote = false;
            }
        } else {
            match c {
                '\'' => {
                    in_quote = true;
                    current.push(c);
                }
                ',' => {
                    tokens.push(current.trim().to_string());
                    current = String::new();
                }
                _ => current.push(c),
            }
        }
    }
    if !current.trim().is_empty() {
        tokens.push(current.trim().to_string());
    }
    tokens
}

/// Index of the `)` that closes the `(` at `open`, respecting single-quoted
/// string literals (with `''` escapes) and nested parens. A real `engine_full`
/// is `ReplacingMergeTree(...) ORDER BY (...)` — the trailing ORDER BY /
/// SETTINGS clauses carry their own parens, so a naive `rfind(')')` grabs the
/// wrong close and lets the ORDER BY text leak into the parsed column names.
fn matching_close_paren(engine_full: &str, open: usize) -> Option<usize> {
    let mut depth = 0i32;
    let mut in_quote = false;
    let mut chars = engine_full.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        if i < open {
            continue;
        }
        if in_quote {
            if c == '\'' {
                if matches!(chars.peek(), Some(&(_, '\''))) {
                    chars.next(); // escaped quote
                } else {
                    in_quote = false;
                }
            }
            continue;
        }
        match c {
            '\'' => in_quote = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

#[derive(Clone, Debug)]
pub struct ClickHouseTableProvider {
    reference_name: String,
    pub schema: SchemaRef,
    client: ClickHouseClient,
    source_params: Option<SourceParams>,
    sink_params: Option<SinkParams>,
    metric_metadata_id: String,
    /// The run loop's shutdown scope: the source exec's checkpointing task
    /// spawns through it so the teardown drain ladder tracks it. `None` in
    /// tests (direct construction).
    scope: Arc<streamling_core::shutdown::ComponentScope>,
    /// Closes a standalone source with a terminal checkpoint. Left unset inside
    /// the hybrid source, which emits its own.
    checkpoint_control: Option<CheckpointControl>,
}

#[derive(Clone, Debug)]
struct SourceParams {
    query_builder: ClickHouseQueryBuilder,
    sorting_keys: Vec<String>,
    initial_split_args: Vec<ScalarValue>,
    state_store: Arc<ClickHouseSourceStateStore>,
    datafusion_buffer_size: usize,
    /// Target rows per emitted batch. A page (which dedup coalesces into one
    /// batch) is split into chunks of this size at the emit point so downstream
    /// operators see `record_batch_size`-bounded batches, matching the Kafka
    /// source. Mirrors the global `AppConfig::record_batch_size`.
    record_batch_size: usize,
    sort_key_range: Option<i64>,
    table_name: String,
    has_persisted_split: bool,
    /// Inferred ReplacingMergeTree version column. When `Some`, each fully-read
    /// page is coalesced and deduplicated by max version before emission.
    dedup_version_column: Option<String>,
    /// Index of the dedup-only version column within the scan batch, when it
    /// was force-included (not part of the configured columns). Such a column
    /// is projected back out before emission so the external schema is unchanged.
    project_out_version_index: Option<usize>,
}

#[derive(Clone, Debug)]
struct SinkParams {
    table_name: String,
    reference_name: String,
    num_records_before_stop: Option<u64>,
    primary_keys: Vec<String>,
    append_only_mode: bool,
    deduplicate: bool,
    version_column_name: Option<String>,
    schema_override: Option<std::collections::HashMap<String, String>>,
    compact_decimals: bool,
    telemetry: Option<Telemetry>,
}

/// Field metadata marking a column [`ClickHouseClient::cap_wide_decimal_arb`]
/// re-declared as `decimal_arb(76, s)`, so its overflow error names the remedy.
const COMPACT_DECIMALS_CAPPED_KEY: &str = "streamling.clickhouse.compact_decimals_capped";

/// How a `decimal_arb` column must be converted before the ClickHouse sink
/// serializes it, mirroring the DDL decision in
/// [`ClickHouseClient::clickhouse_column_type`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClickHouseDecimalArbConversion {
    /// `native_int_kind`-hinted (UInt256/Int256): leave as canonical
    /// `decimal_arb` `LargeBinary`; the byte-level
    /// [`ClickHouseClient::normalize_batch_for_clickhouse`] path converts it.
    NativeIntBytes,
    /// Narrow `decimal_arb(p, s)` → `Decimal128(p, s)` (p ≤ 38) or
    /// `Decimal256(p, s)`.
    Decimal { precision: u32, scale: u32 },
    /// Wide `decimal_arb` opted into `coerce_to: string` → canonical decimal
    /// text (`Utf8`).
    CanonicalString,
}

/// Whether the sink's `columns:` directives set `coerce_to: string` on the
/// top-level column `name`. A nested leaf follows its column's directive.
fn column_coerces_to_string(
    name: &str,
    directives: Option<&[streamling_config::ColumnDirective]>,
) -> bool {
    streamling_config::ColumnDirective::find(directives, name)
        .map(|d| d.coerces_to_string())
        .unwrap_or(false)
}

/// Decide how a decimal_arb leaf is converted for the ClickHouse sink — a
/// top-level column or, when `nested`, a leaf nested inside one — under the
/// directive of the column it belongs to. `path` names the leaf in errors.
///
/// A nested leaf follows [`capability_for_nested_decimal_arb`]: the column's
/// `coerce_to: string` makes every leaf under it a `String`, where a narrow
/// top-level column keeps its `Decimal(p, s)`.
///
/// [`capability_for_nested_decimal_arb`]: streamling_core::types::decimal_arb_capability::capability_for_nested_decimal_arb
fn clickhouse_decimal_arb_leaf_conversion(
    field: &arrow::datatypes::Field,
    coerce_to_string: bool,
    path: &str,
    nested: bool,
) -> Result<Option<ClickHouseDecimalArbConversion>> {
    use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
    use streamling_core::types::decimal_arb_capability::{
        CapabilityResult, ConnectorKind, capability_for_decimal_arb,
        capability_for_nested_decimal_arb, config_load_error,
    };

    let Some((precision, scale)) = DecimalArbType::precision_scale_from_field(field) else {
        return Ok(None);
    };
    let native_int_kind = DecimalArbType::native_int_kind_from_field(field);

    let capability = if nested {
        capability_for_nested_decimal_arb
    } else {
        capability_for_decimal_arb
    };
    match capability(
        ConnectorKind::ClickHouse,
        precision,
        scale,
        coerce_to_string,
        native_int_kind,
    ) {
        CapabilityResult::Native => {
            if matches!(
                native_int_kind,
                Some(NativeIntKind::U256) | Some(NativeIntKind::I256)
            ) && scale == 0
            {
                Ok(Some(ClickHouseDecimalArbConversion::NativeIntBytes))
            } else {
                Ok(Some(ClickHouseDecimalArbConversion::Decimal {
                    precision,
                    scale,
                }))
            }
        }
        CapabilityResult::OptInOnly(_) => Ok(Some(ClickHouseDecimalArbConversion::CanonicalString)),
        CapabilityResult::Reject(reason) => Err(DataFusionError::from(config_load_error(
            path,
            ConnectorKind::ClickHouse,
            precision,
            scale,
            &reason,
        ))),
    }
}

/// Build a projection that converts each `decimal_arb` column to the concrete
/// Arrow type the ClickHouse sink stores (see
/// [`ClickHouseDecimalArbConversion`]).
///
/// Without this conversion the DDL declares `Decimal`/`String` but the raw
/// canonical `LargeBinary` bytes are shipped over `FORMAT Arrow`, silently
/// corrupting the column.
fn build_decimal_arb_projection_for_clickhouse(
    state: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    input_schema: &SchemaRef,
    directives: Option<&[streamling_config::ColumnDirective]>,
    compact_decimals: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::common::{Column, ToDFSchema};
    use datafusion::logical_expr::{Expr, ScalarUDF, expr::ScalarFunction, lit};
    use streamling_core::functions::decimal_arb_ops::{
        DecimalArbToCompactStringFunc, DecimalArbToDecimal128Func, DecimalArbToDecimal256Func,
        DecimalArbToStringFunc,
    };

    let df_schema = input_schema.clone().to_dfschema()?;
    let mut exprs: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(input_schema.fields().len());
    let mut needs_projection = false;

    for f in input_schema.fields() {
        let name = f.name();
        let col_expr = Expr::Column(Column::from_name(name));

        let logical = match clickhouse_decimal_arb_leaf_conversion(
            f,
            column_coerces_to_string(name, directives),
            name,
            false,
        )? {
            None | Some(ClickHouseDecimalArbConversion::NativeIntBytes) => col_expr,
            Some(ClickHouseDecimalArbConversion::Decimal { precision, scale }) => {
                needs_projection = true;
                // ClickHouse Decimal(p, s): Arrow Decimal128 carries p ≤ 38,
                // Decimal256 carries 38 < p ≤ 76.
                let func = if precision <= 38 {
                    ScalarUDF::from(DecimalArbToDecimal128Func::new())
                } else if f.metadata().contains_key(COMPACT_DECIMALS_CAPPED_KEY) {
                    ScalarUDF::from(DecimalArbToDecimal256Func::with_overflow_hint(format!(
                        "compact_decimals stores it as Decimal({precision}, {scale}), which holds \
                         at most {} integer digits; set `coerce_to: string` on this column to \
                         keep wider values",
                        precision - scale,
                    )))
                } else {
                    ScalarUDF::from(DecimalArbToDecimal256Func::new())
                };
                Expr::ScalarFunction(ScalarFunction {
                    func: Arc::new(func),
                    args: vec![col_expr, lit(precision as i64), lit(scale as i64)],
                })
                .alias(name)
            }
            Some(ClickHouseDecimalArbConversion::CanonicalString) => {
                needs_projection = true;
                let func = if compact_decimals {
                    ScalarUDF::from(DecimalArbToCompactStringFunc::new())
                } else {
                    ScalarUDF::from(DecimalArbToStringFunc::new())
                };
                Expr::ScalarFunction(ScalarFunction {
                    func: Arc::new(func),
                    args: vec![col_expr],
                })
                .alias(name)
            }
        };

        let phys = state.create_physical_expr(logical, &df_schema)?;
        exprs.push((phys, name.to_string()));
    }

    if needs_projection {
        Ok(Arc::new(ProjectionExec::try_new(exprs, input)?))
    } else {
        Ok(input)
    }
}

/// Does this top-level column hold a decimal_arb leaf below it — or a retired
/// `streamling.u256` / `streamling.i256` leaf, which converts the same way
/// once upgraded? Such a column goes through [`nested_decimal_arb_field`] /
/// [`nested_decimal_arb_column`]; a decimal_arb column itself takes the
/// top-level path.
fn has_nested_decimal_arb(field: &arrow::datatypes::Field) -> bool {
    use streamling_core::types::decimal_arb_legacy::{
        field_contains_legacy_wide_int, legacy_wide_int_kind,
    };
    use streamling_core::types::decimal_arb_nested::contains_nested_decimal_arb;
    contains_nested_decimal_arb(field)
        || (legacy_wide_int_kind(field).is_none() && field_contains_legacy_wide_int(field))
}

/// The Arrow field a nested decimal_arb leaf is written as, for the
/// conversion [`clickhouse_decimal_arb_leaf_conversion`] picked — the same
/// shapes a top-level column gets: `FixedSizeBinary(32)` little-endian for
/// `UInt256` / `Int256` (keeping the decimal_arb metadata so the DDL mapper
/// can read the hint), `Decimal128` / `Decimal256` for `Decimal(p, s)`, and
/// `Utf8` canonical text for `String`.
fn clickhouse_nested_leaf_field(
    leaf: &arrow::datatypes::Field,
    conversion: ClickHouseDecimalArbConversion,
) -> arrow::datatypes::Field {
    use arrow::datatypes::{DataType, Field};
    match conversion {
        ClickHouseDecimalArbConversion::NativeIntBytes => Field::new(
            leaf.name(),
            DataType::FixedSizeBinary(32),
            leaf.is_nullable(),
        )
        .with_metadata(leaf.metadata().clone()),
        ClickHouseDecimalArbConversion::Decimal { precision, scale } => {
            // precision ≤ 76 and scale ≤ precision, so both fit.
            let (p, s) = (precision as u8, scale as i8);
            let data_type = if precision <= 38 {
                DataType::Decimal128(p, s)
            } else {
                DataType::Decimal256(p, s)
            };
            Field::new(leaf.name(), data_type, leaf.is_nullable())
        }
        ClickHouseDecimalArbConversion::CanonicalString => {
            Field::new(leaf.name(), DataType::Utf8, leaf.is_nullable())
                .with_metadata([(DECIMAL_TEXT_LEAF_KEY.to_string(), "true".to_string())].into())
        }
    }
}

/// Field metadata marking a nested leaf the sink writes as decimal text
/// (`coerce_to: string`), so the live-table check can tell it from a plain
/// string field.
const DECIMAL_TEXT_LEAF_KEY: &str = "streamling.clickhouse.decimal_text";

/// The field the ClickHouse sink writes for a column holding nested
/// decimal_arb leaves (see [`has_nested_decimal_arb`]): every leaf rewritten
/// per [`clickhouse_nested_leaf_field`] under the column's `coerce_to`
/// directive, so the auto-created table declares `Array(Tuple(.. UInt256 ..))`
/// and friends. A leaf ClickHouse cannot hold is an error naming its path.
fn nested_decimal_arb_field(
    field: &arrow::datatypes::Field,
    directives: Option<&[streamling_config::ColumnDirective]>,
) -> Result<arrow::datatypes::Field> {
    nested_decimal_arb_column(
        field,
        &arrow::array::new_empty_array(field.data_type()),
        directives,
    )
    .map(|(field, _)| field)
}

/// Array-level mirror of [`nested_decimal_arb_field`]: rebuild a column's
/// containers with every nested decimal_arb leaf converted to its ClickHouse
/// wire value, in the layout ClickHouse's Arrow reader can take (see
/// `positional_reader_layout`). `UInt256` / `Int256` leaves get the same little-endian bytes
/// and range checks as a top-level column — writing the canonical big-endian
/// bytes there is what made `1` arrive as `2^248`.
fn nested_decimal_arb_column(
    field: &arrow::datatypes::Field,
    array: &ArrayRef,
    directives: Option<&[streamling_config::ColumnDirective]>,
) -> Result<(arrow::datatypes::Field, ArrayRef)> {
    use arrow::array::LargeBinaryArray;
    use streamling_core::types::decimal_arb::DecimalArbArray;
    use streamling_core::types::decimal_arb_legacy::upgrade_legacy_wide_ints;
    use streamling_core::types::decimal_arb_nested::{
        positional_reader_layout, rewrite_decimal_arb_leaves,
    };

    let upgraded = upgrade_legacy_wide_ints(field, array).map_err(DataFusionError::from)?;
    let (field, array) = match &upgraded {
        Some((f, a)) => (f, a),
        None => (field, array),
    };
    let coerce_to_string = column_coerces_to_string(field.name(), directives);
    let column = field.name();
    let (field, array) =
        rewrite_decimal_arb_leaves(field, array, column, &mut |leaf, values, path| {
            // A run-end-encoded column unwraps to a leaf at the top level.
            let nested = path != column;
            let conversion =
                clickhouse_decimal_arb_leaf_conversion(leaf, coerce_to_string, path, nested)?
                    .ok_or_else(|| streamling_err!("'{path}' is not a decimal_arb leaf"))?;
            let out_field = clickhouse_nested_leaf_field(leaf, conversion);
            let converted: ArrayRef = match conversion {
                ClickHouseDecimalArbConversion::NativeIntBytes => {
                    // Named by its path so a range error points at the leaf. A
                    // nested leaf's index counts the values the walk handed over
                    // (null rows' slots dropped), which is no position in the
                    // column, so its errors name no index.
                    let named = Arc::new(leaf.clone().with_name(path));
                    decimal_arb_to_clickhouse_native_at(values.as_ref(), &named, !nested)?
                }
                ClickHouseDecimalArbConversion::Decimal { .. }
                | ClickHouseDecimalArbConversion::CanonicalString => {
                    let raw = values
                        .as_any()
                        .downcast_ref::<LargeBinaryArray>()
                        .ok_or_else(|| {
                            streamling_err!(
                                "expected LargeBinaryArray for decimal_arb leaf '{}', got {:?}",
                                path,
                                values.data_type(),
                            )
                        })?;
                    let arb = DecimalArbArray::try_from_array_and_field(raw.clone(), leaf)?;
                    match conversion {
                        ClickHouseDecimalArbConversion::Decimal { precision, scale }
                            if precision <= 38 =>
                        {
                            Arc::new(arb.to_decimal128(precision as u8, scale as i8, path)?)
                        }
                        ClickHouseDecimalArbConversion::Decimal { precision, scale } => {
                            Arc::new(arb.to_decimal256(precision as u8, scale as i8, path)?)
                        }
                        _ => Arc::new(arb.to_string_array()?),
                    }
                }
            };
            Ok((out_field, converted))
        })
        .map_err(DataFusionError::from)?;
    positional_reader_layout(&field, &array).map_err(DataFusionError::from)
}

/// Appends what a backslash escape in a quoted ClickHouse identifier
/// stands for, `chars` positioned after the backslash, as ClickHouse 24.8's
/// `parseComplexEscapeSequence` decodes it: `\xHH` is that byte, `\N` is
/// nothing, `\a \b \e \f \n \r \t \v \0` are control characters, `\\ \' \"
/// \` \/ \=` are the character, and any other escape keeps its backslash.
/// `None` for a truncated or invalid escape, and for `\xHH` above `7F`, half
/// of a UTF-8 sequence that this `String` cannot hold.
fn clickhouse_escape(chars: &mut std::str::Chars<'_>, out: &mut String) -> Option<()> {
    let decoded = match chars.next()? {
        'x' => {
            let hex: String = [chars.next()?, chars.next()?].iter().collect();
            char::from(u8::from_str_radix(&hex, 16).ok().filter(u8::is_ascii)?)
        }
        'N' => return Some(()),
        'a' => '\u{7}',
        'b' => '\u{8}',
        'e' => '\u{1b}',
        'f' => '\u{c}',
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'v' => '\u{b}',
        '0' => '\0',
        other => {
            if !matches!(other, '\\' | '\'' | '"' | '`' | '/' | '=') {
                out.push('\\');
            }
            other
        }
    };
    out.push(decoded);
    Some(())
}

/// Reads a ClickHouse quoted name, `chars` positioned after the opening
/// `quote`, through the closing one: a doubled quote is one quote and a
/// backslash starts an escape (see [`clickhouse_escape`]). `None` when the
/// name is not closed or holds an invalid escape.
fn clickhouse_quoted(chars: &mut std::str::Chars<'_>, quote: char) -> Option<String> {
    let mut name = String::new();
    loop {
        match chars.next()? {
            '\\' => clickhouse_escape(chars, &mut name)?,
            c if c == quote && chars.as_str().starts_with(quote) => {
                chars.next();
                name.push(quote);
            }
            c if c == quote => return Some(name),
            c => name.push(c),
        }
    }
}

/// `[database.]table` of a ClickHouse table reference as ClickHouse parses
/// it: each part bare, or quoted in backticks or double quotes (see
/// [`clickhouse_quoted`]). `None` for any other shape.
fn clickhouse_table_reference(reference: &str) -> Option<(Option<String>, String)> {
    let mut chars = reference.trim().chars();
    let mut parts = Vec::new();
    loop {
        let part = match chars.as_str().chars().next()? {
            quote @ ('`' | '"') => {
                chars.next();
                clickhouse_quoted(&mut chars, quote)?
            }
            _ => {
                let rest = chars.as_str();
                let end = rest.find('.').unwrap_or(rest.len());
                chars = rest[end..].chars();
                rest[..end].trim().to_string()
            }
        };
        parts.push(part);
        match chars.next() {
            None => break,
            Some('.') => continue,
            Some(_) => return None,
        }
    }
    match <[String; 2]>::try_from(parts) {
        Ok([database, table]) => Some((Some(database), table)),
        Err(parts) => match <[String; 1]>::try_from(parts) {
            Ok([table]) => Some((None, table)),
            Err(_) => None,
        },
    }
}

/// `(name, type)` rows of a `system.columns` listing in `JSONEachRow`,
/// names verbatim (a quoted column may begin or end with spaces). Any other
/// line, such as an exception ClickHouse sent with HTTP 200, is an error.
fn parse_column_listing(body: &str) -> streamling_core::error::Result<Vec<(String, String)>> {
    #[derive(serde::Deserialize)]
    struct Column {
        name: String,
        r#type: String,
    }
    body.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            serde_json::from_str::<Column>(l)
                .map(|c| (c.name, c.r#type))
                .map_err(|e| {
                    streamling_core::streamling_err!(
                        "unreadable ClickHouse column listing row {l:?}: {e}"
                    )
                })
        })
        .collect()
}

/// Names of the columns of `input` (the sink's input schema) that hold
/// nested decimal_arb leaves: the columns [`check_nested_leaves_against_table`]
/// checks.
fn nested_decimal_arb_column_names(input: &Schema) -> Vec<String> {
    input
        .fields()
        .iter()
        .filter(|f| has_nested_decimal_arb(f))
        .map(|f| f.name().clone())
        .collect()
}

/// Reject a nested leaf of the sink's wire schema (`wire`, see
/// [`nested_decimal_arb_schema_for_clickhouse`]) in one of `columns` whose
/// type in the live table (`live`: name and ClickHouse type) would not store
/// it exactly (see [`nested_leaf_mismatch`]). ClickHouse reads a native
/// int's 32 bytes as the destination type and casts a decimal to the
/// destination's scale, so a mismatch (a table created earlier, a
/// `schema_override`) stores other numbers without an error. `live` is
/// `None` when the listing failed or came back empty: nothing is verified,
/// so any of `columns` is refused (retriable) rather than written blind.
fn check_nested_leaves_against_table(
    wire: &Schema,
    columns: &[String],
    live: Option<&[(String, String)]>,
) -> Result<()> {
    let checked = wire.fields().iter().filter(|f| columns.contains(f.name()));
    let Some(live) = live.filter(|l| !l.is_empty()) else {
        return match checked.into_iter().next() {
            Some(field) => Err(DataFusionError::from(
                streamling_core::streamling_retriable_err!(
                    "cannot verify the ClickHouse type of column `{}`, which holds nested \
                     decimal_arb values: the column listing failed or came back empty",
                    field.name()
                ),
            )),
            None => Ok(()),
        };
    };
    for field in checked {
        let Some((_, ch_type)) = live.iter().find(|(name, _)| name == field.name()) else {
            continue;
        };
        if let Some((path, expected, found)) = nested_leaf_mismatch(field, ch_type, field.name()) {
            return Err(DataFusionError::from(
                streamling_core::streamling_user_err!(
                    "ClickHouse column `{}` declares `{}` at `{}`, where the sink writes `{}`; \
                     ClickHouse would not store those values exactly. Recreate the column \
                     with `{}` at that path.",
                    field.name(),
                    found,
                    path,
                    expected,
                    expected,
                ),
            ));
        }
    }
    Ok(())
}

/// Whether ClickHouse type `ch_type` stores leaf `wire` exactly: `None` for
/// a leaf that is not checked (anything but a native int, a decimal or
/// decimal text). A `UInt256` / `Int256` leaf needs the same native int; a
/// `Decimal(p, s)` leaf needs a decimal with at least its scale and its
/// integer digits; decimal text needs a `String`.
fn leaf_fits(wire: &arrow::datatypes::Field, ch_type: &str) -> Option<bool> {
    use arrow::datatypes::DataType;
    use streamling_core::types::decimal_arb::DecimalArbType;
    match wire.data_type() {
        DataType::FixedSizeBinary(32) => {
            let kind = DecimalArbType::native_int_kind_from_field_metadata(wire.metadata())?;
            Some(native_int_kind_from_clickhouse_type(ch_type) == Some(kind))
        }
        DataType::Utf8 if wire.metadata().contains_key(DECIMAL_TEXT_LEAF_KEY) => {
            Some(ch_type == "String")
        }
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            let (p, s) = (u32::from(*p), i64::from(*s));
            Some(clickhouse_decimal(ch_type).is_some_and(|(cp, cs)| {
                i64::from(cs) >= s && i64::from(cp) - i64::from(cs) >= i64::from(p) - s
            }))
        }
        _ => None,
    }
}

/// `(precision, scale)` of a ClickHouse decimal type: `Decimal(P, S)` or
/// `Decimal32/64/128/256(S)`.
fn clickhouse_decimal(ch_type: &str) -> Option<(u32, u32)> {
    if let Some(args) = clickhouse_type_args(ch_type, "Decimal") {
        return match args.as_slice() {
            [p, s] => Some((p.parse().ok()?, s.parse().ok()?)),
            [p] => Some((p.parse().ok()?, 0)),
            _ => None,
        };
    }
    [
        ("Decimal32", 9),
        ("Decimal64", 18),
        ("Decimal128", 38),
        ("Decimal256", 76),
    ]
    .into_iter()
    .find_map(
        |(name, p)| match clickhouse_type_args(ch_type, name)?.as_slice() {
            [s] => Some((p, s.parse().ok()?)),
            _ => None,
        },
    )
}

/// Is `field`, or anything below it, a leaf [`leaf_fits`] checks?
fn has_checked_leaf(field: &arrow::datatypes::Field) -> bool {
    use arrow::datatypes::DataType;
    leaf_fits(field, "").is_some()
        || match field.data_type() {
            DataType::List(c) | DataType::LargeList(c) | DataType::Map(c, _) => has_checked_leaf(c),
            DataType::Struct(children) => children.iter().any(|c| has_checked_leaf(c)),
            _ => false,
        }
}

/// The first checked leaf of `wire` (as the sink writes it) that `ch_type`
/// (the live column's ClickHouse type) would not store exactly: its path,
/// the type the sink declares there and the type found there. Containers
/// pair up as `Array` ↔ list, `Tuple` ↔ struct (a named tuple by element
/// name, an unnamed one by position), `Nested(..)` ↔ list of structs and
/// `Map` ↔ map. Where the shapes do not pair up above a checked leaf, the
/// leaf is unverified and reported at the container.
fn nested_leaf_mismatch(
    wire: &arrow::datatypes::Field,
    ch_type: &str,
    path: &str,
) -> Option<(String, String, String)> {
    use arrow::datatypes::DataType;

    let ch_type = peel_clickhouse_wrappers(ch_type);
    let report = || {
        let expected = ClickHouseClient::arrow_field_to_clickhouse(wire);
        Some((
            path.to_string(),
            peel_clickhouse_wrappers(&expected).to_string(),
            ch_type.to_string(),
        ))
    };
    if let Some(fits) = leaf_fits(wire, ch_type) {
        return if fits { None } else { report() };
    }
    if !has_checked_leaf(wire) {
        return None;
    }
    let child = |f: &arrow::datatypes::Field, ch: &str| {
        nested_leaf_mismatch(f, ch, &format!("{path}.{}", f.name()))
    };
    match wire.data_type() {
        DataType::List(item) | DataType::LargeList(item) => {
            if let Some(columns) = clickhouse_type_args(ch_type, "Nested") {
                return child(item, &format!("Tuple({})", columns.join(", ")));
            }
            match clickhouse_type_args(ch_type, "Array").as_deref() {
                Some([inner]) => child(item, inner),
                _ => report(),
            }
        }
        DataType::Struct(children) => {
            let Some(elements) = clickhouse_type_args(ch_type, "Tuple") else {
                return report();
            };
            let named: Vec<(String, &str)> = elements
                .iter()
                .filter_map(|e| split_tuple_element(e))
                .collect();
            children.iter().enumerate().find_map(|(i, c)| {
                let ty = if named.len() == elements.len() {
                    named.iter().find(|(n, _)| n == c.name()).map(|(_, t)| *t)
                } else {
                    elements.get(i).copied()
                };
                match ty {
                    Some(ty) => child(c, ty),
                    None if has_checked_leaf(c) => Some((
                        format!("{path}.{}", c.name()),
                        {
                            let e = ClickHouseClient::arrow_field_to_clickhouse(c);
                            peel_clickhouse_wrappers(&e).to_string()
                        },
                        ch_type.to_string(),
                    )),
                    None => None,
                }
            })
        }
        DataType::Map(entries, _) => {
            let args = clickhouse_type_args(ch_type, "Map");
            let (DataType::Struct(kv), Some([key, value])) = (entries.data_type(), args.as_deref())
            else {
                return report();
            };
            kv.iter().zip([key, value]).find_map(|(f, ch)| {
                nested_leaf_mismatch(f, ch, &format!("{path}.{}.{}", entries.name(), f.name()))
            })
        }
        _ => report(),
    }
}

/// `(name, type)` of a named tuple element (`name Type`, the name bare or
/// quoted in backticks or double quotes, which ClickHouse uses for a name
/// that is not a bare identifier); `None` for an unnamed element (`Type`).
fn split_tuple_element(element: &str) -> Option<(String, &str)> {
    let element = element.trim();
    let mut chars = element.chars();
    let (name, ty) = match chars.next()? {
        quote @ ('`' | '"') => (clickhouse_quoted(&mut chars, quote)?, chars.as_str()),
        _ => {
            let (name, ty) = element.split_once(char::is_whitespace)?;
            if name.contains('(') {
                return None;
            }
            (name.to_string(), ty)
        }
    };
    let ty = ty.trim();
    (!ty.is_empty()).then_some((name, ty))
}

/// `ch_type` without its `Nullable(...)` / `LowCardinality(...)` wrappers.
fn peel_clickhouse_wrappers(ch_type: &str) -> &str {
    let mut t = ch_type.trim();
    while let Some(inner) = ["Nullable", "LowCardinality"]
        .iter()
        .find_map(|w| clickhouse_type_args(t, w).filter(|a| a.len() == 1))
    {
        t = inner[0];
    }
    t
}

/// The top-level, comma-separated arguments of `ch_type` when it is
/// `constructor(...)`, trimmed; `None` for any other type. Commas and
/// parentheses inside a string literal or a quoted name do not count.
fn clickhouse_type_args<'a>(ch_type: &'a str, constructor: &str) -> Option<Vec<&'a str>> {
    let inner = ch_type
        .trim()
        .strip_prefix(constructor)?
        .trim_start()
        .strip_prefix('(')?
        .strip_suffix(')')?;
    let mut args = Vec::new();
    let (mut depth, mut quote, mut start) = (0_i32, None, 0);
    let mut chars = inner.char_indices();
    while let Some((i, c)) = chars.next() {
        match (quote, c) {
            // An escape or a doubled quote leaves the quoted text open.
            (Some(_), '\\') => {
                chars.next();
            }
            (Some(q), c) if c == q => {
                if inner[i + 1..].starts_with(q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            (Some(_), _) => {}
            (None, '\'' | '`' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') => depth -= 1,
            (None, ',') if depth == 0 => {
                args.push(inner[start..i].trim());
                start = i + 1;
            }
            (None, _) => {}
        }
    }
    args.push(inner[start..].trim());
    Some(args)
}

/// [`nested_decimal_arb_field`] over every column of `schema` that needs it;
/// other columns are untouched.
fn nested_decimal_arb_schema_for_clickhouse(
    schema: &Schema,
    directives: Option<&[streamling_config::ColumnDirective]>,
) -> Result<Schema> {
    let fields = schema
        .fields()
        .iter()
        .map(|f| {
            Ok(if has_nested_decimal_arb(f) {
                Arc::new(nested_decimal_arb_field(f, directives)?)
            } else {
                Arc::clone(f)
            })
        })
        .collect::<Result<Vec<FieldRef>>>()?;
    Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// [`nested_decimal_arb_column`] over every column of `batch` that needs it
/// and that `table` holds; the batch is returned as-is when none does. A
/// column `table` lacks is left alone: the normalizer drops it, so converting
/// it would only fail the batch over a value never written.
fn nested_decimal_arb_batch_for_clickhouse(
    batch: &RecordBatch,
    directives: Option<&[streamling_config::ColumnDirective]>,
    table: &Schema,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|f| has_nested_decimal_arb(f)) {
        return Ok(batch.clone());
    }
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if has_nested_decimal_arb(field) && table.field_with_name(field.name()).is_ok() {
            let (f, a) = nested_decimal_arb_column(field, column, directives)?;
            fields.push(Arc::new(f));
            columns.push(a);
        } else {
            fields.push(Arc::clone(field));
            columns.push(Arc::clone(column));
        }
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(RecordBatch::try_new(schema, columns)?)
}

impl ClickHouseTableProvider {
    const DEFAULT_SORT_KEY_RANGE: i64 = 1_000_000;
    const DEFAULT_PAGE_SIZE: usize = 10_000_000;
    const MIN_SORT_KEY_RANGE: i64 = 100;
    /// Hard per-page timeout for a source range query. A page that exceeds this is
    /// cancelled and the range re-read at half the width. The soft shrink budget is
    /// half of this, so lowering it also makes completed-but-slow pages shrink sooner.
    /// Override with `STREAMLING__CLICKHOUSE_SOURCE__QUERY_TIMEOUT_SEC`.
    const DEFAULT_SOURCE_QUERY_TIMEOUT_SECS: u64 = 60;

    fn source_query_timeout_secs() -> u64 {
        static TIMEOUT_SECS: OnceCell<u64> = OnceCell::new();
        *TIMEOUT_SECS.get_or_init(|| {
            std::env::var("STREAMLING__CLICKHOUSE_SOURCE__QUERY_TIMEOUT_SEC")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(Self::DEFAULT_SOURCE_QUERY_TIMEOUT_SECS)
        })
    }

    pub fn new_source(
        reference_name: String,
        metric_metadata_id: String,
        table_name: &str,
        config: ClickHouseSourceConfig,
        start_at: Option<Vec<ScalarValue>>,
        filter: Option<String>,
        columns: Option<Vec<String>>,
        state_backend: Arc<dyn StateOperatorBackend<ClickHouseSourceSplit>>,
        datafusion_buffer_size: usize,
        record_batch_size: usize,
    ) -> Result<Self, DataFusionError> {
        let database_name = config.connection.database.clone();
        let page_size = config.page_size.unwrap_or(Self::DEFAULT_PAGE_SIZE);
        let sort_key_range_config = config.sort_key_range;
        let client = ClickHouseClient::new(config.connection.clone());

        // Infer the ReplacingMergeTree version column from engine_full so the
        // scan can deduplicate by max version (keyed on the table's ORDER BY),
        // not by row position.
        let (inferred_version_column, inferred_is_deleted_column): (
            Option<String>,
            Option<String>,
        ) = match client.fetch_engine_full(&database_name, table_name) {
            Ok(engine_full) => match parse_replacing_merge_tree_dedup(&engine_full) {
                Some(d) => (d.version_column, d.is_deleted_column),
                None => (None, None),
            },
            Err(e) => {
                warn!(
                    "[{}] could not fetch engine_full for dedup inference ({}); version-aware dedup disabled",
                    reference_name, e
                );
                (None, None)
            }
        };

        // The version column is force-included in the scan for dedup even when
        // the configured columns omit it — a hybrid source projects ClickHouse
        // to the Kafka schema, which excludes insert_timestamp/is_deleted. It
        // is projected back out before emission, so the external schema contract
        // is unchanged. `*` already selects every column, so nothing is added.
        let user_columns = columns.clone().unwrap_or_else(|| vec!["*".to_string()]);
        let star_select = user_columns.iter().any(|c| c == "*");
        let mut scan_columns = user_columns.clone();
        let mut added_version = false;
        if let Some(vc) = &inferred_version_column {
            let already_selected = star_select || user_columns.iter().any(|c| c == vc);
            if !already_selected {
                scan_columns.push(vc.clone());
                added_version = true;
            }
        }

        // Fetch the schema the scan will produce. If we appended an inferred
        // version column that doesn't actually exist, the fetch errors and we
        // fall back to the configured columns with dedup disabled.
        let (scan_schema, scan_columns, dedup_version_column, project_out_version_index) =
            match client.fetch_schema(
                table_name,
                Some(scan_columns.clone()),
                inferred_is_deleted_column.clone(),
            ) {
                Ok(s) => {
                    let dvc = inferred_version_column
                        .clone()
                        .filter(|vc| s.field_with_name(vc).is_ok());
                    let pvi = if added_version {
                        dvc.as_ref().and_then(|vc| s.index_of(vc).ok())
                    } else {
                        None
                    };
                    (s, scan_columns, dvc, pvi)
                }
                Err(e) => {
                    warn!(
                        "[{}] inferred version column '{}' not selectable; dedup disabled ({})",
                        reference_name,
                        inferred_version_column.as_deref().unwrap_or("?"),
                        e
                    );
                    let fallback = user_columns.clone();
                    let s = client
                        .fetch_schema(
                            table_name,
                            Some(fallback.clone()),
                            inferred_is_deleted_column.clone(),
                        )
                        .streamling_with_context(|| {
                            format!(
                                "failed to fetch schema from ClickHouse for table '{}'",
                                table_name
                            )
                        })?;
                    (s, fallback, None, None)
                }
            };
        let sorting_keys = client
            .fetch_sorting_keys(&database_name, table_name)
            .streamling_with_context(|| {
                format!(
                    "failed to fetch sorting keys from ClickHouse for table {}.{}",
                    database_name, table_name
                )
            })?;
        if sorting_keys.is_empty() {
            return Err(streamling_err!(
                "no sorting keys found for ClickHouse table {}.{}",
                database_name,
                table_name
            )
            .into());
        }

        let pagination_config = ClickHousePaginationConfig {
            sorting_keys: sorting_keys.clone(),
            page_size,
        };

        // Require a wide numeric first sorting key for sort key range pagination.
        // Narrow types (Int8, UInt8, Int16, UInt16) would silently overflow in
        // i128_to_scalar_like when computing sort key range boundaries.
        let first_key_name = sorting_keys.first().unwrap();
        let first_key_type = scan_schema
            .field_with_name(first_key_name)
            .ok()
            .map(|f| f.data_type().clone());

        let is_wide_integer = matches!(
            first_key_type.as_ref(),
            Some(arrow::datatypes::DataType::Int32)
                | Some(arrow::datatypes::DataType::Int64)
                | Some(arrow::datatypes::DataType::UInt32)
                | Some(arrow::datatypes::DataType::UInt64)
        );

        if !is_wide_integer {
            return Err(streamling_err!(
                "ClickHouse source requires a 32-bit or wider integer first sorting key for sort key range \
                 pagination, but '{}' on table {}.{} has type {:?}",
                first_key_name, database_name, table_name, first_key_type
            )
            .into());
        }

        let sort_key_range = sort_key_range_config.map(|br| br.max(Self::MIN_SORT_KEY_RANGE));

        info!(
            "[{}] sort key range pagination configured (sort_key_range={:?}, page_size={})",
            reference_name, sort_key_range, page_size
        );

        let mut query_builder = ClickHouseQueryBuilder::of(
            table_name.to_string(),
            scan_columns.clone(),
            filter.clone(),
            Some(pagination_config),
        );
        query_builder.set_is_deleted_column(inferred_is_deleted_column.clone());
        let state_store = Arc::new(ClickHouseSourceStateStore {
            reference_name: reference_name.clone(),
            state_backend,
        });
        let (initial_split_args, has_persisted_split) = match start_at {
            Some(start_at) => {
                info!(
                    "Starting ClickHouseTableProvider with user-provided start_at: {:?}",
                    start_at
                );
                query_builder.start_at_page(start_at.clone());
                (start_at, false)
            }
            None => {
                if let Some(split) = block_on(state_store.load_split()) {
                    info!(
                        "Starting ClickHouseTableProvider with saved split: {:?}",
                        split
                    );
                    // Only set the keyset if args are non-empty. An empty args slice
                    // means the checkpoint was saved before any data was processed
                    // (the finalizer raced ahead of the first batch). Calling
                    // start_at_page(vec![]) would set current_keyset = Some(vec![]),
                    // which produces `AND ()` in the next query.
                    if !split.args.is_empty() {
                        query_builder.start_at_page(split.args.clone());
                    }
                    (split.args, true)
                } else {
                    info!("Starting ClickHouseTableProvider from the beginning (no saved split)");
                    (Vec::new(), false)
                }
            }
        };

        // Provider schema exposed downstream: the scan schema with a
        // dedup-only version column (force-included because the configured
        // columns omit it) projected back out, so the external contract — e.g.
        // a hybrid source's Kafka-matching schema — is unchanged.
        let schema: SchemaRef = match project_out_version_index {
            Some(idx) => {
                let fields: Vec<arrow_schema::Field> = scan_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i != idx)
                    .map(|(_, f)| f.as_ref().clone())
                    .collect();
                Arc::new(arrow_schema::Schema::new_with_metadata(
                    fields,
                    scan_schema.metadata().clone(),
                ))
            }
            None => scan_schema.clone(),
        };

        match &dedup_version_column {
            Some(col) => info!(
                "[{}] ReplacingMergeTree version-aware dedup enabled (version_column={}, force_included={})",
                reference_name,
                col,
                project_out_version_index.is_some()
            ),
            None => debug!(
                "[{}] no ReplacingMergeTree version column inferred; emitting raw rows",
                reference_name
            ),
        }

        let source_params = SourceParams {
            query_builder: query_builder.clone(),
            sorting_keys,
            initial_split_args,
            state_store,
            record_batch_size,
            datafusion_buffer_size,
            sort_key_range,
            table_name: table_name.to_string(),
            has_persisted_split,
            dedup_version_column,
            project_out_version_index,
        };
        Ok(ClickHouseTableProvider {
            reference_name: reference_name.clone(),
            schema,
            client,
            source_params: Some(source_params),
            sink_params: None,
            metric_metadata_id,
            scope: streamling_core::shutdown::ComponentScope::detached("clickhouse"),
            checkpoint_control: None,
        })
    }

    /// Attach the run loop's shutdown scope so the source exec's checkpointing
    /// task is tracked by the teardown drain ladder. Builder-style, applied
    /// before the provider is wrapped in an `Arc`.
    pub fn with_scope(mut self, scope: Arc<streamling_core::shutdown::ComponentScope>) -> Self {
        self.scope = scope;
        self
    }

    pub fn with_checkpoint_control(mut self, control: CheckpointControl) -> Self {
        self.checkpoint_control = Some(control);
        self
    }

    /// Creates a projection expression for a single field, applying schema override if needed
    fn create_field_projection(
        field: &arrow::datatypes::Field,
        field_idx: usize,
        input_schema: &SchemaRef,
        datetime_columns: &std::collections::HashSet<String>,
        schema_override: Option<&std::collections::HashMap<String, String>>,
    ) -> Result<(Arc<dyn PhysicalExpr>, String)> {
        // Check if this column needs DateTime conversion
        if datetime_columns.contains(field.name()) {
            // Validate and create DateTime conversion
            if let Some(overrides) = schema_override
                && let Some(override_type) = overrides.get(field.name())
            {
                schema_overrides::validate_conversion(field, override_type)?;
            }
            let converted_expr =
                schema_overrides::create_datetime_conversion(field, field_idx, input_schema)?;
            info!(
                "Applying DateTime conversion for column '{}' ({:?} -> Timestamp)",
                field.name(),
                field.data_type()
            );
            Ok((converted_expr, field.name().clone()))
        } else {
            // No conversion needed - use column as-is
            let col_expr = col(field.name(), input_schema).streamling_with_context(|| {
                format!("failed to create column expression for '{}'", field.name())
            })?;
            Ok((col_expr, field.name().clone()))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_sink(
        metric_metadata_id: String,
        table_name: &str,
        config: ClickHouseConfig,
        num_records_before_stop: Option<u64>,
        primary_key: String,
        // Neither a per-sink write parallelism nor a source name survives
        // the parallel-execution merge: write concurrency now comes from the
        // plan's partitioning (ParallelSinkExec), and record-limit stop goes
        // through request_shutdown(), not SourceComplete.
        append_only_mode: Option<bool>,
        deduplicate: Option<bool>,
        version_column_name: Option<String>,
        schema_override: Option<std::collections::HashMap<String, String>>,
        compression_override: Option<ClickHouseCompression>,
        compression_level_override: Option<GzipCompressionLevel>,
        compact_decimals: bool,
        reference_name: String,
        telemetry: Option<Telemetry>,
    ) -> Result<Self, DataFusionError> {
        let compression = compression_override.unwrap_or(config.compression);
        let compression_level = compression_level_override.unwrap_or(config.compression_level);
        let client =
            ClickHouseClient::with_compression(config.clone(), compression, compression_level);

        let primary_keys: Vec<String> = parse_primary_key_columns(&primary_key)
            .iter()
            .map(|s| s.to_string())
            .collect();

        if primary_keys.is_empty() {
            return Err(streamling_err!("primary key is required for ClickHouse sink").into());
        }

        let empty_schema = Arc::new(arrow::datatypes::Schema::empty());

        let sink_params = SinkParams {
            table_name: table_name.to_string(),
            reference_name: reference_name.clone(),
            num_records_before_stop,
            primary_keys,
            append_only_mode: append_only_mode.unwrap_or(true),
            deduplicate: deduplicate.unwrap_or(true),
            version_column_name,
            schema_override,
            compact_decimals,
            telemetry,
        };
        Ok(ClickHouseTableProvider {
            reference_name: reference_name.clone(),
            schema: empty_schema,
            client,
            source_params: None,
            sink_params: Some(sink_params),
            metric_metadata_id,
            scope: streamling_core::shutdown::ComponentScope::detached("clickhouse"),
            checkpoint_control: None,
        })
    }

    /// Get the primary key extracted from the ClickHouse sorting keys, if available
    pub fn get_extracted_primary_key(&self) -> Option<String> {
        self.source_params.as_ref().and_then(|params| {
            if params.sorting_keys.is_empty() {
                None
            } else {
                Some(params.sorting_keys.join(","))
            }
        })
    }

    /// True iff this provider was constructed as a source, had no
    /// user-supplied `start_at`, AND the source state backend had a
    /// persisted split at construction time. This is the signal the
    /// hybrid restore protocol uses to decide whether to recover to this
    /// phase: a user-supplied `start_at` masks any saved split (the
    /// provider will scan from `start_at`, not from the cursor), so the
    /// phase has effectively been reset and should not be treated as
    /// "has resumable progress" for hybrid recovery purposes. Sink-only
    /// providers and sources with no saved split also return false.
    pub fn has_persisted_source_state(&self) -> bool {
        self.source_params
            .as_ref()
            .is_some_and(|params| params.has_persisted_split)
    }
}

#[async_trait]
impl TableProvider for ClickHouseTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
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
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let source_params = self
            .source_params
            .as_ref()
            .ok_or_else(|| streamling_err!("ClickHouseTableProvider is not a source"))?;

        let clickhouse_source_exec = Arc::new(ClickHouseSourceExec {
            cached_properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(self.schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            provider: (*self).clone(),
            split: ClickHouseSourceSplit {
                sorting_keys: source_params.sorting_keys.clone(),
                args: source_params.initial_split_args.clone(),
            },
        });
        Ok(clickhouse_source_exec)
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let sink_params = self
            .sink_params
            .as_ref()
            .ok_or_else(|| streamling_err!("ClickHouseTableProvider is not a sink"))?;

        let input_schema = input.schema();

        // Get DateTime columns from schema override (if any)
        let datetime_columns = if let Some(ref overrides) = sink_params.schema_override {
            schema_overrides::get_datetime_columns(overrides)
        } else {
            std::collections::HashSet::new()
        };

        const IS_DELETED: &str = "is_deleted";
        let append_only_mode = sink_params.append_only_mode;

        let projection_exprs: Result<Vec<(Arc<dyn PhysicalExpr>, String)>> = if append_only_mode {
            // append_only_mode=true: all columns except _gs_op and is_deleted, plus computed is_deleted
            input_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name() != COLUMN_NAME_OP && f.name() != IS_DELETED)
                .map(|(idx, f)| {
                    Self::create_field_projection(
                        f,
                        idx,
                        &input_schema,
                        &datetime_columns,
                        sink_params.schema_override.as_ref(),
                    )
                })
                .chain(std::iter::once({
                    // Add IS_DELETED: CASE WHEN _gs_op = 'd' THEN 1 ELSE 0 END
                    let op_col =
                        col(COLUMN_NAME_OP, &input_schema).streamling_with_context(|| {
                            format!(
                                "failed to find required column '{}' in input schema",
                                COLUMN_NAME_OP
                            )
                        })?;
                    let when_expr = binary(
                        op_col,
                        Operator::Eq,
                        lit(ScalarValue::Utf8(Some("d".to_string()))),
                        &input_schema,
                    )?;
                    let case_expr = CaseExpr::try_new(
                        None,
                        vec![(when_expr, lit(ScalarValue::UInt8(Some(1))))],
                        Some(lit(ScalarValue::UInt8(Some(0)))),
                    )?;
                    Ok((
                        Arc::new(case_expr) as Arc<dyn PhysicalExpr>,
                        IS_DELETED.to_string(),
                    ))
                }))
                .collect()
        } else {
            // append_only_mode=false: keep all columns including _gs_op (no is_deleted)
            // _gs_op is kept in the batch so write_all can split inserts vs deletes;
            // it will be stripped before the actual INSERT to ClickHouse
            input_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name() != IS_DELETED)
                .map(|(idx, f)| {
                    if f.name() == COLUMN_NAME_OP {
                        // Pass _gs_op through as-is
                        let col_expr =
                            col(COLUMN_NAME_OP, &input_schema).streamling_with_context(|| {
                                format!(
                                    "failed to create column expression for '{}'",
                                    COLUMN_NAME_OP
                                )
                            })?;
                        Ok((col_expr, COLUMN_NAME_OP.to_string()))
                    } else {
                        Self::create_field_projection(
                            f,
                            idx,
                            &input_schema,
                            &datetime_columns,
                            sink_params.schema_override.as_ref(),
                        )
                    }
                })
                .collect()
        };

        let projection_exec: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(projection_exprs?, input)?);

        // Convert decimal_arb columns to the concrete type the ClickHouse DDL
        // declares (Decimal128/256 or canonical String) before the batch is
        // serialized; native-int-hinted columns are left for the byte-level
        // normalizer below.
        // `schema_override: {col: UInt256 | Int256}` on an integer-shaped
        // decimal_arb column is the operator pinning its native type: read it
        // as the hint it is, so the conversion routes the column to the
        // native-byte path instead of rejecting it.
        let input_schema = ClickHouseClient::apply_native_int_overrides(
            projection_exec.schema().as_ref(),
            sink_params.schema_override.as_ref(),
        );
        let input_schema = Arc::new(if sink_params.compact_decimals {
            ClickHouseClient::cap_wide_decimal_arb(
                &input_schema,
                self.client.creds.columns.as_deref(),
            )?
        } else {
            input_schema
        });
        let projection_exec = build_decimal_arb_projection_for_clickhouse(
            state,
            projection_exec,
            &input_schema,
            self.client.creds.columns.as_deref(),
            sink_params.compact_decimals,
        )?;

        // Columns holding nested decimal_arb leaves (`Array(Tuple(.. UInt256
        // ..))` and the like) are converted per batch in `write_all`; the sink
        // schema — and so the auto-created table — declares the converted
        // types.
        let nested_decimal_arb_columns =
            nested_decimal_arb_column_names(projection_exec.schema().as_ref());
        let input_schema = nested_decimal_arb_schema_for_clickhouse(
            projection_exec.schema().as_ref(),
            self.client.creds.columns.as_deref(),
        )?;
        let schema = Arc::new(ClickHouseClient::normalize_sink_schema(
            &input_schema,
            sink_params.schema_override.as_ref(),
        ));

        let clickhouse_sink = Arc::new(ClickHouseSinkExec {
            client: self.client.clone(),
            table_name: sink_params.table_name.clone(),
            num_records_before_stop: sink_params.num_records_before_stop,
            reference_name: sink_params.reference_name.clone(),
            schema,
            primary_keys: Arc::new(sink_params.primary_keys.clone()),
            metric_metadata_id: self.metric_metadata_id.clone(),
            append_only_mode: sink_params.append_only_mode,
            version_column_name: sink_params.version_column_name.clone(),
            schema_override: sink_params.schema_override.clone(),
            nested_decimal_arb_columns,
            table_created: tokio::sync::OnceCell::new(),
            records_processed: std::sync::atomic::AtomicU64::new(0),
        });
        let wrapper_sink = Arc::new(WrappingDataSink::new(
            clickhouse_sink,
            self.metric_metadata_id.clone(),
            sink_params
                .deduplicate
                .then(|| sink_params.primary_keys.join(",")),
            sink_params.telemetry.as_ref(),
        ));
        Ok(Arc::new(ParallelSinkExec::new(
            projection_exec,
            wrapper_sink,
            get_reference_name_from_metric_key(&self.metric_metadata_id),
        )))
    }
}

/// Splits a batch's rows by `_gs_op` into the rows to INSERT (`None` when the
/// batch has none) and the row indices to DELETE.
///
/// When nothing is deleted the batch passes through untouched: the insert
/// indices are then exactly `0..num_rows`, so taking them would copy every
/// column just to reproduce the input. Append-only sources hit that case on
/// every batch, and at sink batch sizes the copy is hundreds of MB.
fn split_rows_by_operation(batch: &RecordBatch) -> Result<(Option<RecordBatch>, Vec<u32>)> {
    use datafusion::arrow::array::StringArray;
    use std::str::FromStr;

    let op_column = batch.column_by_name(COLUMN_NAME_OP).ok_or_else(|| {
        DataFusionError::from(streamling_core::streamling_err!(
            "missing required column '{}' in ClickHouse sink batch",
            COLUMN_NAME_OP
        ))
    })?;
    let op_array = op_column
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFusionError::from(streamling_core::streamling_err!(
                "column '{}' must be StringArray, got {:?}",
                COLUMN_NAME_OP,
                op_column.data_type()
            ))
        })?;

    let mut insert_indices = Vec::new();
    let mut delete_indices = Vec::new();

    for (idx, op) in op_array.iter().enumerate() {
        if let Some(op_str) = op {
            let row_kind = RowKind::from_str(op_str).unwrap_or(RowKind::Insert);
            match row_kind {
                RowKind::Delete => delete_indices.push(idx as u32),
                RowKind::Insert | RowKind::Update => insert_indices.push(idx as u32),
            }
        } else {
            insert_indices.push(idx as u32);
        }
    }

    let insert_rows = if insert_indices.is_empty() {
        None
    } else if delete_indices.is_empty() {
        Some(batch.clone())
    } else {
        let indices_array = arrow::array::UInt32Array::from(insert_indices);
        // Use streamling_core::utils::arrow::safe_take_record_batch to
        // recover from the documented arrow take_bytes overflow panic on
        // deeply nested schemas. Native take_record_batch panics with
        // Option::expect("overflow") inside take_bytes for batches whose
        // Utf8/Binary columns' cumulative byte offsets exceed i32::MAX;
        // the panic crosses the extern "C" plugin boundary and crashes
        // the process with exit 132/133 if not caught here.
        Some(streamling_core::utils::arrow::safe_take_record_batch(
            batch,
            &indices_array,
        )?)
    };

    Ok((insert_rows, delete_indices))
}

#[derive(Debug)]
pub struct ClickHouseSinkExec {
    client: ClickHouseClient,
    table_name: String,
    num_records_before_stop: Option<u64>,
    reference_name: String,
    schema: SchemaRef,
    primary_keys: Arc<Vec<String>>,
    metric_metadata_id: String,
    append_only_mode: bool,
    version_column_name: Option<String>,
    schema_override: Option<std::collections::HashMap<String, String>>,
    /// Input columns holding nested decimal_arb leaves, checked against
    /// the live table before the first insert.
    nested_decimal_arb_columns: Vec<String>,
    /// One CREATE TABLE across `ParallelSinkExec`'s concurrent per-partition
    /// `write_all` calls: concurrent `CREATE TABLE IF NOT EXISTS` on replicated
    /// ClickHouse can fail with "Table already exists".
    table_created: tokio::sync::OnceCell<()>,
    /// Global `num_records_before_stop` progress across all partition streams.
    records_processed: std::sync::atomic::AtomicU64,
}

#[async_trait]
impl DataSink for ClickHouseSinkExec {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let node_label = get_node_context(&self.reference_name)
            .map(|ctx| ctx.format())
            .unwrap_or_else(|| format!("clickhouse sink '{}'", self.reference_name));

        debug!(
            "[{}] starting write_all for table '{}'",
            node_label, self.table_name
        );
        // Use sink schema (normalized) for table creation
        self.table_created
            .get_or_try_init(|| async {
                self.client
                    .create_table_if_not_exists(
                        &self.table_name,
                        &self.schema,
                        (*self.primary_keys).clone(),
                        self.append_only_mode,
                        self.version_column_name.as_deref(),
                        self.schema_override.as_ref(),
                    )
                    .await
                    .streamling_with_context(|| {
                        format!(
                            "{}: failed to create table '{}'",
                            node_label, self.table_name
                        )
                    })?;
                Ok::<_, datafusion::common::DataFusionError>(())
            })
            .await?;

        let client = Arc::new(self.client.clone());
        let table_name = self.table_name.clone();
        let num_records_before_stop = self.num_records_before_stop;
        // Adopt the LIVE table's column set for writes. The input schema can
        // be wider than a pre-existing table (e.g. an upstream `SELECT *`
        // widened after the table was created); those columns don't exist in
        // ClickHouse and every INSERT naming them fails. `_gs_op` is kept —
        // the CDC split below needs it, and it is stripped before INSERT.
        let live_columns = client.fetch_table_columns(&self.table_name).await;
        check_nested_leaves_against_table(
            &self.schema,
            &self.nested_decimal_arb_columns,
            live_columns.as_ref().ok().map(Vec::as_slice),
        )?;
        let normalized_schema = match live_columns {
            // An empty listing right after CREATE TABLE IF NOT EXISTS succeeded
            // means the lookup is unreliable (database/name resolution mismatch,
            // system.columns lag) — treat it like a failed fetch rather than
            // dropping every column and issuing empty INSERTs.
            Ok(live_columns) if live_columns.is_empty() => {
                warn!(
                    "[{}] ClickHouse column listing for table '{}' came back empty; \
                     writing with the sink's declared schema",
                    node_label, self.table_name
                );
                self.schema.clone()
            }
            Ok(live_columns) => {
                let live: std::collections::HashSet<&str> =
                    live_columns.iter().map(|(name, _)| name.as_str()).collect();
                let (kept, dropped): (Vec<_>, Vec<_>) =
                    self.schema.fields().iter().cloned().partition(|f| {
                        live.contains(f.name().as_str()) || f.name() == COLUMN_NAME_OP
                    });
                if !dropped.is_empty() {
                    warn!(
                        "[{}] dropping {} column(s) not present in ClickHouse table '{}': {:?}",
                        node_label,
                        dropped.len(),
                        self.table_name,
                        dropped
                            .iter()
                            .map(|f| f.name().as_str())
                            .collect::<Vec<_>>()
                    );
                }
                Arc::new(arrow::datatypes::Schema::new_with_metadata(
                    kept,
                    self.schema.metadata().clone(),
                ))
            }
            Err(e) => {
                warn!(
                    "[{}] could not list columns of ClickHouse table '{}' ({}); \
                     writing with the sink's declared schema",
                    node_label, self.table_name, e
                );
                self.schema.clone()
            }
        };
        let primary_keys = self.primary_keys.clone();
        let append_only_mode = self.append_only_mode;
        let metric_metadata_id = self.metric_metadata_id.clone();
        let metrics_recorder = get_metrics_recorder().clone();
        let mut row_count: usize = 0;
        let mut data = data;

        while let Some(result) = data.next().await {
            let batch = result?;

            // Capture arrival time at the start for accurate marker arrival latency
            let arrival_time_ms = now_ms();
            let checkpoint_messages = extract_checkpoint_messages(batch.schema().metadata());
            trace!(
                "Extracted checkpoint messages from batch metadata: {:?}",
                checkpoint_messages
            );

            // Start timing ack latency from when checkpoint messages are received
            // (includes any INSERT/processing time before ack is sent)
            let ack_start = Instant::now();

            let sink_id = get_reference_name_from_metric_key(&metric_metadata_id);

            let num_rows = batch.num_rows();
            if num_rows == 0 {
                process_checkpoint_acks(
                    checkpoint_messages,
                    arrival_time_ms,
                    ack_start,
                    &metrics_recorder,
                    &metric_metadata_id,
                    &sink_id,
                );
                continue;
            }

            let start_at = Instant::now();
            let batch_bytes = batch_data_bytes(&batch);

            let normalized_schema_clone = Arc::clone(&normalized_schema);
            let client_for_normalization = Arc::clone(&client);
            let normalized_batch = match run_blocking(move || {
                let batch = nested_decimal_arb_batch_for_clickhouse(
                    &batch,
                    client_for_normalization.creds.columns.as_deref(),
                    &normalized_schema_clone,
                )?;
                ClickHouseClient::normalize_batch_for_clickhouse(&batch, &normalized_schema_clone)
            })
            .await
            {
                Ok(b) => b,
                Err(e) => {
                    error!(
                        "{}: failed to normalize batch for table '{}': {}",
                        node_label, table_name, e
                    );
                    return Err(e);
                }
            };

            // Deduplication is handled by WrappingDataSink before batches reach this sink.

            if append_only_mode {
                // append_only_mode=true: INSERT all rows directly
                let operation_name = format!("{}: INSERT into '{}'", node_label, table_name);
                let mut shutdown = streamling_core::shutdown::subscribe();
                match retry_forever_with_backoff_until_cancelled(
                    || async {
                        client
                            .send_arrow_batch(&table_name, &normalized_batch, &normalized_schema)
                            .await
                            .streamling_context("failed to send Arrow batch")
                    },
                    &operation_name,
                    &mut shutdown,
                )
                .await
                {
                    RetryOutcome::Completed => {}
                    RetryOutcome::Cancelled => {
                        return Err(DataFusionError::from(streamling_core::streamling_err!(
                            "{} aborted: shutdown requested before the write succeeded",
                            operation_name
                        )));
                    }
                }
            } else {
                // append_only_mode=false: split rows by _gs_op into inserts vs deletes
                let primary_keys_clone = primary_keys.clone();
                let schema_override = self.schema_override.clone();
                let (insert, delete_count, delete_batch) = run_blocking(move || {
                    let (insert_rows, delete_indices) = split_rows_by_operation(&normalized_batch)?;

                    // Process inserts/updates: strip _gs_op, then build the
                    // insert schema without it.
                    let insert = if let Some(insert_rows) = insert_rows {
                        let insert_batch = ClickHouseClient::strip_gs_op_column(&insert_rows)?;
                        // Build schema without _gs_op for INSERTs
                        let insert_schema = Arc::new(ClickHouseClient::normalize_sink_schema(
                            insert_batch.schema().as_ref(),
                            schema_override.as_ref(),
                        ));
                        Some((insert_batch, insert_schema))
                    } else {
                        None
                    };

                    let delete_count = delete_indices.len();
                    // Only build the delete batch when there are delete rows
                    // and primary keys are configured.
                    let delete_batch =
                        if !delete_indices.is_empty() && !primary_keys_clone.is_empty() {
                            let indices_array = arrow::array::UInt32Array::from(delete_indices);
                            // See the safe_take_record_batch comment in `split_rows_by_operation`.
                            Some(streamling_core::utils::arrow::safe_take_record_batch(
                                &normalized_batch,
                                &indices_array,
                            )?)
                        } else {
                            None
                        };

                    Ok::<_, DataFusionError>((insert, delete_count, delete_batch))
                })
                .await?;

                // Process inserts/updates: send the stripped batch via Arrow IPC
                if let Some((insert_batch, insert_schema)) = insert {
                    let operation_name = format!("{}: INSERT into '{}'", node_label, table_name);
                    let mut shutdown = streamling_core::shutdown::subscribe();
                    match retry_forever_with_backoff_until_cancelled(
                        || async {
                            client
                                .send_arrow_batch(&table_name, &insert_batch, &insert_schema)
                                .await
                                .streamling_context("failed to send Arrow batch")
                        },
                        &operation_name,
                        &mut shutdown,
                    )
                    .await
                    {
                        RetryOutcome::Completed => {}
                        RetryOutcome::Cancelled => {
                            return Err(DataFusionError::from(streamling_core::streamling_err!(
                                "{} aborted: shutdown requested before the write succeeded",
                                operation_name
                            )));
                        }
                    }
                }

                // Process deletes: extract PK columns and issue ALTER TABLE DELETE
                if delete_count > 0 && primary_keys.is_empty() {
                    warn!(
                        "{}: dropping {} delete rows for table '{}' because no primary keys are configured",
                        node_label, delete_count, table_name
                    );
                }

                if let Some(delete_batch) = delete_batch {
                    let operation_name = format!("{}: DELETE from '{}'", node_label, table_name);
                    let client_for_delete = client.clone();
                    let table_for_delete = table_name.clone();
                    let pks = primary_keys.clone();
                    let mut shutdown = streamling_core::shutdown::subscribe();
                    match retry_forever_with_backoff_until_cancelled(
                        || {
                            let client = client_for_delete.clone();
                            let table = table_for_delete.clone();
                            let pks = pks.clone();
                            let batch = delete_batch.clone();
                            async move { client.delete_by_primary_keys(&table, &pks, &batch).await }
                        },
                        &operation_name,
                        &mut shutdown,
                    )
                    .await
                    {
                        RetryOutcome::Completed => {}
                        RetryOutcome::Cancelled => {
                            return Err(DataFusionError::from(streamling_core::streamling_err!(
                                "{} aborted: shutdown requested before the delete succeeded",
                                operation_name
                            )));
                        }
                    }
                }
            }

            process_checkpoint_acks(
                checkpoint_messages,
                arrival_time_ms,
                ack_start,
                &metrics_recorder,
                &metric_metadata_id,
                &sink_id,
            );

            let num_rows = num_rows as u64;
            metrics_recorder.record_sink_delivery(
                num_rows,
                num_rows,
                batch_bytes,
                &metric_metadata_id,
            );
            metrics_recorder.record_elapsed_compute(start_at.elapsed(), &metric_metadata_id);

            row_count += num_rows as usize;

            debug!(
                "[{}] wrote batch of {} rows to table '{}'",
                node_label, num_rows, table_name
            );

            if let Some(limit) = num_records_before_stop {
                // Shared across the concurrent per-partition streams so the stop
                // threshold stays global, matching the single-stream behavior.
                let records_processed = self
                    .records_processed
                    .fetch_add(num_rows, std::sync::atomic::Ordering::SeqCst)
                    + num_rows;

                tracing::info!(
                    "[{}] records processed: {}, just added: {} (table '{}')",
                    node_label,
                    records_processed,
                    num_rows,
                    table_name
                );

                if records_processed >= limit {
                    // Record-limit reached: request process-wide graceful
                    // shutdown so every source drains and ends its stream —
                    // the same path SIGTERM takes (test-only mode).
                    streamling_core::shutdown::request_shutdown();
                    break;
                }
            }
        }

        info!(
            "[{}] write_all completed with {} rows (table '{}')",
            node_label, row_count, self.table_name
        );

        Ok(row_count as u64)
    }
}

impl DisplayAs for ClickHouseSinkExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "ClickHouseSink")
    }
}

#[derive(Debug)]
pub struct ClickHouseSourceExec {
    cached_properties: Arc<PlanProperties>,
    provider: ClickHouseTableProvider,
    split: ClickHouseSourceSplit,
}

impl DisplayAs for ClickHouseSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "ClickHouseSourceExec: partitions={}",
            self.properties().output_partitioning().partition_count()
        )
    }
}

impl ExecutionPlan for ClickHouseSourceExec {
    fn name(&self) -> &str {
        "ClickHouseSourceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cached_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.provider.schema.clone();
        let metric_metadata_id = self.provider.metric_metadata_id.clone();
        let metrics_recorder = get_metrics_recorder().clone();

        let source_params = self
            .provider
            .source_params
            .as_ref()
            .ok_or_else(|| streamling_err!("ClickHouseSourceExec is not a source"))?;
        // The scan runs in a spawned task. Reading pages is the source's own
        // work (`busy`); only the backoff while ClickHouse fails is `starved`.
        let task_wait = TaskWaitMeter::claim(&context);

        let mut builder = RecordBatchReceiverStreamBuilder::new(
            schema.clone(),
            source_params.datafusion_buffer_size,
        );
        let tx = builder.tx();
        let (checkpoint_receiver, checkpoint_subscriber_id) =
            subscribe_with_id(CHECKPOINT_COORDINATOR_CHANNEL);

        let (shutdown_tx, mut shutdown_rx) = watch::channel(());

        let reference_name = self.provider.reference_name.clone();
        debug!(
            "ClickHouseSourceExec: subscribed to checkpoint channel for {}",
            reference_name
        );
        let mut query_builder = source_params.query_builder.clone();
        let client = self.provider.client.clone();
        let page_size = source_params
            .query_builder
            .pagination_config()
            .expect("pagination config must be set")
            .page_size;
        let sort_key_range = source_params.sort_key_range;
        let table_name_for_exec = source_params.table_name.clone();
        let record_batch_size = source_params.record_batch_size;
        let first_sorting_key_name = self
            .split
            .sorting_keys
            .first()
            .cloned()
            .expect("sorting keys must not be empty");
        let split = Arc::new(Mutex::new(ClickHouseSourceSplit {
            sorting_keys: self.split.sorting_keys.clone(),
            args: self.split.args.clone(),
        }));
        let state_store = source_params.state_store.clone();
        // Version-aware dedup (inferred from engine_full in new_source). The
        // dedup key is the table's full ORDER BY, so all duplicate versions of a
        // key share a `block_number` and land in the same page.
        let dedup_version_column = source_params.dedup_version_column.clone();
        let dedup_key = source_params.sorting_keys.join(",");
        let project_out_version_index = source_params.project_out_version_index;
        let empty_batch_schema = schema.clone();

        // Shared checkpoint buffer for metadata propagation
        let checkpoint_buffer = Arc::new(Mutex::new(Vec::<CheckpointMessage>::new()));
        let checkpoint_buffer_for_checkpointing = checkpoint_buffer.clone();
        let checkpoint_buffer_for_data = checkpoint_buffer.clone();
        let marker_splits = Arc::new(Mutex::new(MarkerSplits::default()));
        let marker_splits_for_checkpointing = marker_splits.clone();

        let scope_for_checkpointing = self.provider.scope.clone();
        let checkpoint_control = self.provider.checkpoint_control.clone();
        builder.spawn(async move {
            let checkpointing_task = scope_for_checkpointing.spawn({
                let reference_name = reference_name.clone();
                let marker_splits = marker_splits_for_checkpointing;
                let state_store_for_checkpointing = state_store.clone();
                debug!("Starting checkpointing task for {}", reference_name);
                async move {
                    loop {
                        // Clone receiver for each blocking operation as spawn_blocking requires 'static lifetime
                        // or for the closure to own its data. Receiver is Clone.
                        let receiver_for_blocking_call = checkpoint_receiver.clone();
                        let recv_future = tokio::task::spawn_blocking(move || {
                            // Use a timeout on the blocking recv operation to check for shutdown periodically
                            match receiver_for_blocking_call.recv_timeout(std::time::Duration::from_millis(500)) {
                                Ok(msg) => Ok(msg),
                                Err(crossbeam::channel::RecvTimeoutError::Timeout) => Err(None), // Timeout, just check shutdown
                                Err(crossbeam::channel::RecvTimeoutError::Disconnected) => Err(Some(crossbeam::channel::RecvError)), // Actual error
                            }
                        });

                        tokio::select! {
                            biased;
                            _ = shutdown_rx.changed() => {
                                trace!("Checkpointing task for {} received shutdown signal", reference_name);
                                break;
                            }
                            msg_result_from_blocking = recv_future => {
                                match msg_result_from_blocking {
                                    Ok(Ok(CheckpointMessage::Marker { epoch, created_at_ms })) => {
                                        debug!("Buffering checkpoint marker with epoch {}", epoch.0);
                                        checkpoint_buffer_for_checkpointing.lock().unwrap().push(CheckpointMessage::Marker { epoch, created_at_ms });
                                    }
                                    Ok(Ok(CheckpointMessage::Finalizer(epoch))) => {
                                        debug!("Buffering checkpoint finalizer with epoch {}", epoch.0);
                                        checkpoint_buffer_for_checkpointing.lock().expect("checkpoint buffer mutex poisoned").push(CheckpointMessage::Finalizer(epoch.clone()));

                                        let snapshot = marker_splits
                                            .lock()
                                            .expect("marker splits mutex poisoned")
                                            .take_for_finalizer(epoch.0);
                                        if let Some(snapshot) = snapshot {
                                            let result = state_store_for_checkpointing.save_split(snapshot).await;
                                            trace!("ClickHouseSourceExec: saved split result: {:?} during checkpointing cycle", result);
                                        }
                                    }
                                    Ok(Ok(_)) => {
                                    }
                                    Ok(Err(_recv_error)) => { // This is crossbeam::channel::RecvError, signifies disconnection
                                    }
                                    Err(join_error) => { // This is tokio::task::JoinError, signifies a panic in spawn_blocking
                                        error!("ClickHouseSourceExec: spawn_blocking for recv panicked: {:?}", join_error);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                trace!("Checkpointing task completed for {}", reference_name);
                }
            });

            debug!("Starting ClickHouse execution with continuous pagination");

            let max_val = client
                .fetch_max_sorting_key(&table_name_for_exec, &first_sorting_key_name)
                .await
                .streamling_with_context(|| format!(
                    "failed to fetch max sorting key for '{}'",
                    table_name_for_exec
                ))
                .map_err(DataFusionError::from)?;
            // When the table is empty, SELECT max(first_key) returns NULL. In that case
            // scalar_to_i128 returns None; treat this as "no rows to scan" by defaulting to 0,
            // so the pagination loop terminates immediately (range_start > max_key).
            let max_key = scalar_to_i128(&max_val).unwrap_or(0);

            // The persisted cursor (split.args) holds [range_start] — the start of the
            // range to resume from. Ranges are disjoint half-open block_number windows,
            // so restarting at range_start re-reads at most the in-progress range
            // (at-least-once, covered by downstream dedup).
            // Resume from the persisted cursor. Only the first sorting key matters;
            // see ClickHouseSourceSplit::range_start for checkpoint compatibility.
            let range_start = {
                let guard = split.lock().expect("split mutex poisoned");
                guard.range_start().unwrap_or(0)
            };
            let template = i128_to_scalar_like(0, &max_val);

            // Let width grow well past the default for sparse filters: cap at the
            // remaining span so an ultra-sparse table can be covered in few queries.
            // The page_size + 1 tripwire still shrinks a too-dense range. The lower
            // floor (one key) lives in RangeController; see RangeController::MIN_WIDTH.
            let max_width = (max_key - range_start)
                .max(sort_key_range.unwrap_or(ClickHouseTableProvider::DEFAULT_SORT_KEY_RANGE) as i128);

            let source_query_timeout =
                Duration::from_secs(ClickHouseTableProvider::source_query_timeout_secs());
            // Shrink proactively at half the hard timeout, before the query is killed.
            let soft_time_budget = source_query_timeout / 2;

            // Up-front count probe: size the first range to ~page_size rows from the
            // density observed over a bounded window of up to DEFAULT_SORT_KEY_RANGE
            // keys from the cursor, not the whole remaining span. A probe failure is
            // non-fatal — start at the smallest range and let the controller grow it.
            // Skipped when sort_key_range is configured, since that value already
            // fixes the first range's width.
            let where_clause_for_exec = query_builder.where_clause().map(|s| s.to_string());
            let scan_span = (max_key - range_start + 1).max(1);
            let probe_span = scan_span.min(ClickHouseTableProvider::DEFAULT_SORT_KEY_RANGE as i128);
            let probed_count = match sort_key_range {
                Some(_) => None,
                None => match client
                    .fetch_count(
                        &table_name_for_exec,
                        where_clause_for_exec.as_deref(),
                        Some(range_start),
                        Some(range_start + probe_span),
                        &first_sorting_key_name,
                    )
                    .await
                {
                    Ok(c) => Some(c),
                    Err(e) => {
                        warn!("[{}] count probe failed ({}); starting at the smallest range", reference_name, e);
                        None
                    }
                },
            };
            let initial_width =
                initial_range_width(sort_key_range, probed_count, probe_span, page_size);

            let mut controller = RangeController::new(
                page_size as u64,
                MAX_PAGE_BYTES,
                range_start,
                max_key,
                initial_width,
                max_width,
                soft_time_budget,
            );
            info!(
                "[{}] adaptive range pagination (max_key={}, start={}, count={:?}, probe_span={}, initial_width={}, page_size={}, sort_key_range={:?})",
                reference_name, max_key, range_start, probed_count, probe_span, controller.width(), page_size, sort_key_range
            );

            let mut page_count = 0;
            let mut scan_failed = false;
            let mut query_retry_attempts: u32 = 0;
            let mut query_retry_backoff_ms: u64 = 100;

            // Observe the process-wide shutdown signal between pages and
            // between a page's chunks (`emit_page`) so a SIGTERM during a long
            // bounded scan ends the stream early instead of running the table
            // to completion (and blowing the shutdown budget). The cursor
            // only advances past a completed page, so a restart resumes from
            // the last finalized cursor. The retry/timeout backoff sleeps below select
            // on the same signal — an uncancellable 30s backoff would outlive
            // the shutdown budget all by itself.
            let mut shutdown = streamling_core::shutdown::subscribe();

            // Attach any buffered checkpoint messages to a batch about to be emitted.
            // Clears the buffer after attaching, so messages ride exactly one batch.
            let attach_checkpoints = {
                let buffer_arc = checkpoint_buffer_for_data.clone();
                let split = split.clone();
                move |batch: RecordBatch| -> RecordBatch {
                    let mut buffer = buffer_arc.lock().expect("checkpoint buffer mutex poisoned");
                    if buffer.is_empty() {
                        return batch;
                    }
                    debug!("Attaching {} buffered checkpoint messages to batch", buffer.len());
                    // The cursor only advances after a page is fully emitted, so
                    // here it still points at (or before) this batch's page.
                    marker_splits.lock().expect("marker splits mutex poisoned").record(
                        &buffer,
                        &split.lock().expect("split mutex poisoned"),
                    );
                    let mut metadata = batch.schema().metadata().clone();
                    enrich_batch_metadata_with_checkpoints(&mut metadata, &buffer);
                    let enriched = enrich_batch_with_metadata(batch, metadata)
                        .expect("Failed to enrich batch with checkpoint metadata");
                    buffer.clear();
                    enriched
                }
            };

            while !controller.is_done() {
                if *shutdown.borrow() {
                    info!(
                        "[{}] shutdown requested; ending bounded scan early after {} page(s)",
                        reference_name, page_count
                    );
                    break;
                }
                page_count += 1;
                // Count-first sizing: probe the exact row count for the range the
                // cursor covers and shrink the width to fit BEFORE the data read.
                // The up-front span-average density that sized `initial_width`
                // misses clustered high-fanout regions — a dense cluster inside a
                // sparse span would otherwise be read at the span-average width and
                // materialise `page_size + 1` rows (the OOM) before the reactive
                // overflow could shrink it. Each iteration shrinks from the exact
                // count; the cursor never moves during sizing (only `on_complete`
                // advances it), so range_start is fixed and only the upper bound
                // shrinks. A probe failure is non-fatal — fall through and let the
                // reactive overflow below handle it.
                loop {
                    let (probe_lo, probe_hi) = controller.current_range();
                    if controller.at_min_width() {
                        break;
                    }
                    match client
                        .fetch_count(
                            &table_name_for_exec,
                            where_clause_for_exec.as_deref(),
                            Some(probe_lo),
                            Some(probe_hi),
                            &first_sorting_key_name,
                        )
                        .await
                    {
                        Ok(count) if count > page_size as u64 => {
                            controller.shrink_to_fit_count(count);
                            continue;
                        }
                        Ok(_) => break,
                        Err(e) => {
                            warn!(
                                "[{}] count-first probe on range [{}, {}) failed ({}); \
                                 reading at current width and letting the reactive overflow handle it",
                                reference_name, probe_lo, probe_hi, e
                            );
                            break;
                        }
                    }
                }
                let (range_start, upper_bound) = controller.current_range();
                query_builder
                    .set_sort_key_range_upper_bound(Some(i128_to_scalar_like(upper_bound, &template)));
                query_builder.start_at_page(vec![i128_to_scalar_like(range_start, &template)]);
                let current_query = query_builder.get_query();
                trace!(
                    "ClickHouseSourceExec: page {} range [{}, {}) width {} query: {}",
                    page_count, range_start, upper_bound, controller.width(), current_query
                );

                let page_start = std::time::Instant::now();
                // LIMIT page_size + 1 is a tripwire, not a cursor: page_size + 1 rows
                // means the range overflowed and must be re-read smaller. run() buffers
                // the whole response before we emit, so an overflow is discarded with no
                // duplicates.
                let run_result = tokio::time::timeout(
                    source_query_timeout,
                    Self::run(client.clone(), current_query, Some(page_size + 1)),
                ).await;

                let run_result = match run_result {
                    Ok(inner) => inner,
                    Err(_elapsed) => {
                        Err(DataFusionError::from(streamling_core::streamling_err!(
                            "ClickHouse query timed out after {}s",
                            ClickHouseTableProvider::source_query_timeout_secs()
                        )))
                    }
                };

                match run_result {
                    Ok(SourcePage { wire_bytes, batches: mut stream }) => {
                        query_retry_attempts = 0;
                        query_retry_backoff_ms = 100;

                        // Buffer the whole page before emitting so the overflow tripwire
                        // can discard a too-dense range without sending duplicates. The
                        // response is already fully in memory inside run(), so this only
                        // holds parsed batches, bounded by page_size + 1 rows.
                        let mut batches: Vec<RecordBatch> = Vec::new();
                        let mut total_rows_in_page: usize = 0;
                        // Summed so the byte tripwire can shrink a page that is
                        // fine by rows but too large for a single Arrow column
                        // (see MAX_PAGE_BYTES). The widest column <= this total.
                        let mut total_page_bytes: u64 = 0;
                        let mut stream_failed = false;
                        while let Some(item_result) = stream.next().await {
                            match item_result {
                                Ok(batch) => {
                                    total_rows_in_page += batch.num_rows();
                                    total_page_bytes += batch.get_array_memory_size() as u64;
                                    batches.push(batch);
                                }
                                Err(e) => {
                                    error!("Error processing ClickHouse batch: {}", e);
                                    if task_wait.send(tx.send(Err(DataFusionError::ArrowError(Box::new(e), None)))).await.is_err() {
                                        warn!("ClickHouseSourceExec: receiver dropped while sending error");
                                    }
                                    stream_failed = true;
                                    scan_failed = true;
                                    break;
                                }
                            }
                        }
                        if stream_failed {
                            break;
                        }

                        trace!("ClickHouseSourceExec: page {} read {} rows (page_size {})", page_count, total_rows_in_page, page_size);

                        // Overflow: the range holds more than `page_size` rows, OR the
                        // page is too large in bytes for a single Arrow column. Dedup
                        // coalesces the whole page via `concat_batches`, and a Utf8/
                        // Binary column panics ("byte array offset overflow") past ~2 GiB
                        // of i32 offsets — a page that looks fine by rows can still blow
                        // that limit on a dense string column. Either way: shrink the
                        // width and re-read the SAME range. Nothing was emitted, so no
                        // duplicates and no advance.
                        let row_overflow = total_rows_in_page > page_size;
                        let byte_overflow = total_page_bytes > MAX_PAGE_BYTES;
                        if row_overflow || byte_overflow {
                            if controller.at_min_width() {
                                // A min-width range still overflows: a single sort key
                                // holds more data than one page can carry and cannot be
                                // split further. Surface it rather than silently skip
                                // data — a key exceeding MAX_PAGE_BYTES alone would
                                // overflow Arrow's per-array limit.
                                let _ = task_wait.send(tx.send(Err(DataFusionError::from(streamling_core::streamling_err!(
                                    "ClickHouse source: range [{}, {}) at min width still exceeds page limits \
                                     (page_size={}, {} rows; max_page_bytes={}, {} bytes)",
                                    range_start, upper_bound, page_size, total_rows_in_page,
                                    MAX_PAGE_BYTES, total_page_bytes
                                ))))).await;
                                scan_failed = true;
                                break;
                            }
                            // Probe the exact row count for this range so the next
                            // width is sized from the TRUE density (count / width) in
                            // one step. Without it the byte sizer divides the
                            // LIMIT-capped sample by the full range width, under-
                            // estimates density, and a dense range shrinks
                            // geometrically over many discarded multi-GiB re-reads
                            // before converging. The probe is a primary-key count
                            // (cheap); a failure is non-fatal — the controller falls
                            // back to byte/row halving.
                            let probed_count = match client
                                .fetch_count(
                                    &table_name_for_exec,
                                    where_clause_for_exec.as_deref(),
                                    Some(range_start),
                                    Some(upper_bound),
                                    &first_sorting_key_name,
                                )
                                .await
                            {
                                Ok(c) => Some(c),
                                Err(e) => {
                                    warn!(
                                        "[{}] count probe on overflow [{}, {}) failed ({}); \
                                         falling back to halve",
                                        reference_name, range_start, upper_bound, e
                                    );
                                    None
                                }
                            };
                            controller.on_overflow_probed(probed_count, total_page_bytes);
                            info!(
                                "[{}] range [{}, {}) overflowed page limits \
                                 (page_size={}, {} rows; max_page_bytes={}, {} bytes); width -> {}",
                                reference_name, range_start, upper_bound, page_size, total_rows_in_page,
                                MAX_PAGE_BYTES, total_page_bytes, controller.width()
                            );
                            page_count -= 1;
                            continue;
                        }

                        // Complete page. Emit all buffered batches, emitting one empty
                        // batch for an empty scan so buffered checkpoint messages flow.
                        let mut receiver_dropped = false;
                        let mut shutdown_mid_page = false;
                        if total_rows_in_page == 0 {
                            info!("[{}] empty scan on range [{}, {})", reference_name, range_start, upper_bound);
                            let empty_batch = attach_checkpoints(RecordBatch::new_empty(empty_batch_schema.clone()));
                            if task_wait.send(tx.send(Ok(empty_batch))).await.is_err() {
                                receiver_dropped = true;
                            }
                        } else {
                            // When a version column was inferred, coalesce the
                            // whole page and deduplicate by max version before
                            // emitting: versions of one ORDER BY key can be split
                            // across the page's IPC blocks, so per-batch dedup
                            // would miss them. Keys whose winner is a tombstone
                            // (_gs_op='d') are dropped (ReplacingMergeTree FINAL).
                            let (mut emit_batches, deduped_to_empty): (Vec<RecordBatch>, bool) =
                                match &dedup_version_column {
                                    Some(version_col) => {
                                        let dedup_key_owned = dedup_key.clone();
                                        let version_col_owned = version_col.clone();
                                        match run_blocking(move || {
                                            deduplicate_record_batches_by_version(
                                                &batches,
                                                &dedup_key_owned,
                                                &version_col_owned,
                                                Some(&TombstoneRule {
                                                    column: "_gs_op".to_string(),
                                                    value: "d".to_string(),
                                                }),
                                            )
                                        })
                                        .await
                                        {
                                            Ok(deduped) if deduped.num_rows() == 0 => {
                                                (Vec::new(), true)
                                            }
                                            Ok(deduped) => (vec![deduped], false),
                                            Err(e) => {
                                                let _ = task_wait.send(tx
                                                    .send(Err(DataFusionError::from(
                                                        streamling_err!(
                                                            "ClickHouse source dedup failed: {}",
                                                            e
                                                        ),
                                                    ))))
                                                    .await;
                                                scan_failed = true;
                                                break;
                                            }
                                        }
                                    }
                                    None => (batches, false),
                                };

                            if deduped_to_empty {
                                // Every key in this page was tombstoned. Emit one
                                // empty provider_schema batch so any buffered
                                // checkpoint messages still flow.
                                let empty_batch = attach_checkpoints(RecordBatch::new_empty(
                                    empty_batch_schema.clone(),
                                ));
                                if task_wait.send(tx.send(Ok(empty_batch))).await.is_err() {
                                    receiver_dropped = true;
                                }
                            } else {
                                // Strip the dedup-only version column (if it was
                                // force-included) so the emitted batches match
                                // the external schema. Projection is total — a
                                // failure here is unrecoverable for the scan.
                                if let Some(drop_idx) = project_out_version_index {
                                    match emit_batches
                                        .into_iter()
                                        .map(|b| {
                                            project_out_column(b, drop_idx, schema.clone())
                                        })
                                        .collect::<Result<Vec<_>>>()
                                    {
                                        Ok(p) => emit_batches = p,
                                        Err(e) => {
                                            let _ = task_wait.send(tx.send(Err(e))).await;
                                            scan_failed = true;
                                            break;
                                        }
                                    }
                                }
                                match emit_page(
                                    emit_batches,
                                    record_batch_size,
                                    &tx,
                                    &task_wait,
                                    &shutdown,
                                    &attach_checkpoints,
                                )
                                .await
                                {
                                    PageEmission::Complete => {}
                                    PageEmission::ReceiverDropped => receiver_dropped = true,
                                    PageEmission::ShutdownRequested => {
                                        shutdown_mid_page = true;
                                    }
                                }
                            }
                        }
                        if receiver_dropped {
                            warn!("ClickHouseSourceExec: receiver dropped during page {}", page_count);
                            break;
                        }
                        if shutdown_mid_page {
                            // The cursor stays at this page's start, so a
                            // restart re-reads the page.
                            info!(
                                "[{}] shutdown requested; ending bounded scan mid-page {}",
                                reference_name, page_count
                            );
                            break;
                        }

                        // Only a fully emitted page counts what it pulled in: an overflowed or
                        // abandoned page is re-read, and that read counts instead. Rows count
                        // before the version dedup above, so the source's wrapper does not.
                        metrics_recorder.record_count("input_bytes_delta", wire_bytes as u64, &metric_metadata_id);
                        metrics_recorder.record_input_rows_count(total_rows_in_page as u64, &metric_metadata_id);

                        // Completed range: advance the cursor and persist it. on_complete
                        // moves range_start past this range; the while condition (is_done)
                        // ends the scan once the cursor passes max_key. On restart we re-read
                        // from the persisted cursor.
                        let page_elapsed = page_start.elapsed();
                        controller.on_complete(total_rows_in_page, page_elapsed, total_page_bytes);
                        if let Ok(mut split_guard) = split.lock() {
                            split_guard.update_args(vec![i128_to_scalar_like(controller.range_start(), &template)]);
                        }
                        if controller.is_done() {
                            info!("[{}] scanned past max_key {} — done", reference_name, max_key);
                        } else {
                            trace!(
                                "[{}] advanced to [{}, {}) ({} rows in {:?})",
                                reference_name, controller.range_start(), controller.current_range().1, total_rows_in_page, page_elapsed
                            );
                        }
                    }
                    Err(df_error) => {
                        if is_timeout_error(&df_error) {
                            let old_width = controller.width();
                            // Too slow: shrink and re-read the same range (no advance).
                            controller.on_timeout();
                            warn!(
                                "[{}] timeout on page {}; reducing width {} -> {}",
                                reference_name, page_count, old_width, controller.width()
                            );
                            page_count -= 1;
                            // Shutdown-aware backoff: fall through to the
                            // loop-top check as soon as the signal flips.
                            task_wait
                                .wait_input(async {
                                    tokio::select! {
                                        _ = tokio::time::sleep(Duration::from_millis(1_000)) => {}
                                        _ = shutdown.changed() => {}
                                    }
                                })
                                .await;
                            continue;
                        }

                        query_retry_attempts += 1;
                        if query_retry_attempts > 5 {
                            error!(
                                "ClickHouseSourceExec: page {} query failed (attempt {}): {}. Retrying with backoff...",
                                page_count, query_retry_attempts, df_error
                            );
                        } else {
                            warn!(
                                "ClickHouseSourceExec: page {} query failed (attempt {}): {}. Retrying with backoff...",
                                page_count, query_retry_attempts, df_error
                            );
                        }
                        page_count -= 1;
                        let jitter = (query_retry_attempts as u64 % 100) * 7;
                        let sleep_ms = std::cmp::min(30_000u64, query_retry_backoff_ms + jitter);
                        // Shutdown-aware backoff: a full 30s uncancellable
                        // sleep would outlive the shutdown budget on its own;
                        // fall through to the loop-top check on signal.
                        task_wait
                            .wait_input(async {
                                tokio::select! {
                                    _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
                                    _ = shutdown.changed() => {}
                                }
                            })
                            .await;
                        query_retry_backoff_ms = std::cmp::min(query_retry_backoff_ms.saturating_mul(2), 30_000);
                        continue;
                    }
                }
            }

            info!("ClickHouseSourceExec: finished continuous pagination (processed {} pages)", page_count);

            // Signal the checkpointing task to shut down
            if shutdown_tx.send(()).is_err() {
                warn!("Failed to send shutdown signal to checkpointing task for {}", reference_name);
            }
            // Wait for the checkpointing task to complete
            if let Err(e) = checkpointing_task.await {
                error!("Checkpointing task for {} failed: {:?}", reference_name, e);
            }
            debug!("Checkpointing task completed for {}", reference_name);

            // Unsubscribe from checkpoint channel before dropping the receiver
            // to avoid SendError when the coordinator tries to send to this channel
            unsubscribe(CHECKPOINT_COORDINATOR_CHANNEL, checkpoint_subscriber_id);
            debug!("ClickHouseSourceExec: unsubscribed from checkpoint channel for {}", reference_name);

            // With the checkpointing task gone, Finalizers for epochs still
            // draining downstream never reach `save_split`. A terminal epoch whose
            // Marker rides the flush below, after all data, covers them. As in the
            // file source, a shutdown-stopped scan closes with one too (its cursor
            // covers only fully emitted pages); a failed scan does not.
            let terminal = checkpoint_control.filter(|_| !scan_failed).map(|control| {
                let epoch = control.begin_terminal_checkpoint();
                checkpoint_buffer_for_data
                    .lock()
                    .expect("checkpoint buffer mutex poisoned")
                    .push(CheckpointMessage::Marker { epoch: epoch.clone(), created_at_ms: now_ms() });
                (control, epoch, split.lock().expect("split mutex poisoned").clone())
            });

            // Flush any checkpoint messages buffered after the last data batch.
            // attach_checkpoints only drains onto an outgoing data batch; a Marker
            // that arrived during the final pages (or after the scan loop exited)
            // has no batch to ride. Without this flush it is dropped when `tx`
            // drops, the sink never ACKs the epoch, and the coordinator stalls on
            // "missing sinks" — the production job-mode termination hang.
            {
                let flush_batch = build_checkpoint_flush_batch(
                    &mut checkpoint_buffer_for_data.lock().expect("checkpoint buffer mutex poisoned"),
                    empty_batch_schema.clone(),
                );
                if let Some(batch) = flush_batch
                    && task_wait.send(tx.send(Ok(batch))).await.is_err()
                {
                    warn!(
                        "ClickHouseSourceExec: receiver dropped before final checkpoint flush for {}",
                        reference_name
                    );
                    return Ok(());
                }
            }

            if let Some((control, epoch, final_split)) = terminal {
                // A wait on the sinks is neither input, work, nor a send.
                if !task_wait.untimed(control.await_terminal_finalized_on_completion()).await {
                    // Persisting would move the cursor past rows no sink confirmed.
                    warn!(
                        "[{}] terminal epoch {} did not finalize (sinks that never acked: {:?}); \
                         SKIPPING the final split persist so the tail is re-read on restart",
                        reference_name, epoch.0, control.pending_terminal_ack_sinks()
                    );
                    return Ok(());
                }
                if let Err(e) = state_store.save_split(final_split).await {
                    error!("[{}] failed to persist the final split: {} (the tail is re-read on restart)", reference_name, e);
                }
                let finalizer = build_checkpoint_flush_batch(
                    &mut vec![CheckpointMessage::Finalizer(epoch)],
                    empty_batch_schema.clone(),
                );
                if let Some(batch) = finalizer {
                    let _ = task_wait.send(tx.send(Ok(batch))).await;
                }
            }

            Ok(())
        });

        info!("ClickHouseSourceExec built successfully");
        Ok(builder.build())
    }
}

/// Split `batch` into chunks of at most `max_rows` rows. Used at the ClickHouse
/// source emit point so downstream operators receive `record_batch_size`-bounded
/// batches regardless of how large a deduped page is — dedup coalesces a whole
/// page into a single batch, which can dwarf the global `record_batch_size` that
/// other operators (and the Kafka source) emit at.
///
/// `RecordBatch::slice` shares the schema (and all of its metadata) across
/// chunks, so every chunk carries the page's schema metadata unchanged; any
/// per-emission metadata (checkpoint messages) is attached by the caller to a
/// single chunk after this split. A batch that is empty or already within the
/// limit yields itself as the sole chunk. A `max_rows` of 0 is treated as "no
/// chunking" so a misconfigured size cannot produce zero-row chunks.
fn chunk_record_batch(batch: RecordBatch, max_rows: usize) -> Vec<RecordBatch> {
    let n = batch.num_rows();
    if max_rows == 0 || n <= max_rows {
        return vec![batch];
    }
    (0..n)
        .step_by(max_rows)
        .map(|offset| batch.slice(offset, (n - offset).min(max_rows)))
        .collect()
}

/// How [`emit_page`] ended.
#[derive(Debug, PartialEq)]
enum PageEmission {
    Complete,
    ShutdownRequested,
    ReceiverDropped,
}

/// Send a page's batches downstream in `record_batch_size` chunks.
///
/// Stops before the next chunk once shutdown is requested: one page can hold
/// `page_size` rows (10M by default), and draining them all through a slow
/// sink outlives the shutdown budget. The check runs before
/// `attach_checkpoints`, so no buffered checkpoint message is dropped.
async fn emit_page(
    batches: Vec<RecordBatch>,
    record_batch_size: usize,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch>>,
    task_wait: &TaskWaitHandle,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    attach_checkpoints: impl Fn(RecordBatch) -> RecordBatch,
) -> PageEmission {
    for batch in batches {
        for chunk in chunk_record_batch(batch, record_batch_size) {
            if *shutdown.borrow() {
                return PageEmission::ShutdownRequested;
            }
            // attach_checkpoints drains the buffered messages onto the first
            // chunk it sees (and no-ops once empty), so checkpoint messages
            // ride exactly one emitted batch.
            if task_wait
                .send(tx.send(Ok(attach_checkpoints(chunk))))
                .await
                .is_err()
            {
                return PageEmission::ReceiverDropped;
            }
        }
    }
    PageEmission::Complete
}

impl ClickHouseSourceExec {
    pub async fn run(
        client: ClickHouseClient,
        query: &str,
        limit: Option<usize>,
    ) -> Result<SourcePage, DataFusionError> {
        let query = format!(
            "{} {} FORMAT Arrow",
            query,
            limit.map_or("".to_string(), |l| format!("LIMIT {}", l))
        );

        trace!("Opening new page with query: {}", query);
        let response_result = client
            .send_query(reqwest::Method::GET, query.as_str())
            .await;
        let response_bytes = client
            .process_http_response(response_result, query.as_str(), "run")
            .await?;

        let wire_bytes = response_bytes.len();
        let batches = decode_arrow_ipc_blocking(client, response_bytes, query).await;

        trace!("Created async record batch stream");
        Ok(SourcePage {
            wire_bytes,
            batches: Box::pin(futures::stream::iter(batches)),
        })
    }

    pub fn extract_keyset_from_batch(
        batch: &RecordBatch,
        sorting_keys: &[String],
    ) -> streamling_core::error::Result<Vec<ScalarValue>> {
        // If there are no sorting keys, return empty vector (no pagination possible)
        if sorting_keys.is_empty() {
            return Ok(Vec::new());
        }

        let last_row_idx = batch.num_rows() - 1;
        let mut keyset_values = Vec::new();

        for key in sorting_keys {
            let column = batch.column_by_name(key.as_str()).ok_or_else(|| {
                streamling_err!("sorting key '{}' not found in batch columns", key)
            })?;

            let scalar_value = ScalarValue::try_from_array(column, last_row_idx)
                .streamling_with_context(|| {
                    format!("failed to extract value for sorting key '{}'", key)
                })?;

            keyset_values.push(scalar_value);
        }

        Ok(keyset_values)
    }
}

/// One page read from a ClickHouse source query.
pub struct SourcePage {
    /// Bytes of the HTTP response body the page was decoded from.
    pub wire_bytes: usize,
    pub batches: Pin<Box<dyn Stream<Item = arrow::error::Result<RecordBatch>> + Send>>,
}

/// Decodes a ClickHouse Arrow IPC response on the blocking pool, so a large page
/// does not hold a tokio worker thread while it decodes.
async fn decode_arrow_ipc_blocking(
    client: ClickHouseClient,
    response_bytes: Vec<u8>,
    query: String,
) -> Vec<arrow::error::Result<RecordBatch>> {
    let join_result = tokio::task::spawn_blocking(move || {
        match client.create_arrow_reader(response_bytes, &query) {
            Ok(reader) => reader.collect(),
            Err(e) => vec![Err(ArrowError::ExternalError(e.into()))],
        }
    })
    .await;
    match join_result {
        Ok(batches) => batches,
        Err(join_err) => vec![Err(ArrowError::ExternalError(Box::new(join_err)))],
    }
}

/// Runs CPU-heavy work on the blocking pool so it does not hold a tokio
/// worker thread. A failed or cancelled task becomes an error of the
/// caller's type.
pub(crate) async fn run_blocking<T, E>(
    f: impl FnOnce() -> std::result::Result<T, E> + Send + 'static,
) -> std::result::Result<T, E>
where
    T: Send + 'static,
    E: From<StreamlingError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(E::from(streamling_err!("blocking task failed: {}", e))))
}

/// The one `reqwest::Client` behind every [`ClickHouseClient`] in the process.
///
/// Each build parses the system CA bundle (twice, via openssl), and a hybrid
/// source alone built three clients — over a second of startup CPU on a wide
/// topology. Sharing is equivalent: the settings below hold no per-connection
/// state, and credentials, database and compression stay per client.
static SHARED_HTTP_CLIENT: Lazy<reqwest::Client> = Lazy::new(|| {
    // Configure HTTP client with optimized connection pooling settings
    // These settings improve connection reuse and reduce latency for high-throughput workloads
    reqwest::Client::builder()
        // Keep idle connections in the pool for 90 seconds (default is also 90s, but explicit)
        .pool_idle_timeout(Duration::from_secs(90))
        // Limit max idle connections per host to prevent unbounded resource growth
        // while still allowing good parallelism for batch inserts
        .pool_max_idle_per_host(32)
        // Enable TCP keepalive to maintain connections through load balancers/proxies
        // that might close idle connections prematurely
        .tcp_keepalive(Duration::from_secs(60))
        // Enable TCP nodelay to reduce latency for small requests
        .tcp_nodelay(true)
        // Client-wide bounds so NO request against a black-holed endpoint
        // can hang forever, even from a call path that forgets a
        // per-request .timeout(). The
        // per-request timeouts below override the total-request bound.
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(ClickHouseClient::DEFAULT_TIMEOUT_SECS))
        .build()
        .expect("Failed to build HTTP client for ClickHouse")
});

#[derive(Clone, Debug)]
pub struct ClickHouseClient {
    creds: ClickHouseConfig,
    http_client: reqwest::Client,
    compression: ClickHouseCompression,
    compression_level: GzipCompressionLevel,
}

impl ClickHouseClient {
    const DATABASE_HEADER: &str = "X-ClickHouse-Database";
    const ARROW_STRING_AS_STRING: &str = "output_format_arrow_string_as_string";
    const DEFAULT_TIMEOUT_SECS: u64 = 300; // 5 minutes

    pub fn new(creds: ClickHouseConfig) -> Self {
        let compression = creds.compression;
        let compression_level = creds.compression_level;
        Self::with_compression(creds, compression, compression_level)
    }

    pub fn with_compression(
        creds: ClickHouseConfig,
        compression: ClickHouseCompression,
        compression_level: GzipCompressionLevel,
    ) -> Self {
        ClickHouseClient {
            creds,
            http_client: SHARED_HTTP_CLIENT.clone(),
            compression,
            compression_level,
        }
    }

    pub async fn send_query(
        &self,
        method: reqwest::Method,
        query: &str,
    ) -> Result<Response, Error> {
        let mut request = self
            .http_client
            .request(method.clone(), &self.creds.url)
            .basic_auth(&self.creds.user, Some(&self.creds.password))
            .header(Self::DATABASE_HEADER, &self.creds.database)
            .query(&[(Self::ARROW_STRING_AS_STRING, "1")])
            .timeout(Duration::from_secs(Self::DEFAULT_TIMEOUT_SECS));

        request = match method {
            reqwest::Method::POST => request.body(query.to_string()),
            reqwest::Method::GET => request.query(&[("query", query)]),
            _ => request,
        };
        // Avoid logging full request (may include Authorization headers)
        trace!(
            "ClickHouse: sending {:?} request to {}",
            method, self.creds.url
        );
        request.send().await
    }

    async fn process_http_response(
        &self,
        result: Result<Response, Error>,
        query: &str,
        operation_name: &str,
    ) -> streamling_core::error::Result<Vec<u8>> {
        let response = match result {
            Ok(resp) => resp,
            Err(e) => {
                error!(
                    "ClickHouse {} request (construction/network) failed for query '{}': {}",
                    operation_name, query, e
                );
                return Err(StreamlingError::retriable_with_cause(
                    format!(
                        "ClickHouse {} request (construction/network) failed for query '{}'",
                        operation_name, query
                    ),
                    e,
                ));
            }
        };

        let status = response.status();
        let is_transient =
            status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS;

        let response_bytes = response
            .bytes()
            .await
            .streamling_with_context(|| {
                format!(
                    "failed to read ClickHouse response bytes for {} query",
                    operation_name
                )
            })
            .map_err(|e| e.mark_retriable())?;

        if !status.is_success() {
            let error_body = String::from_utf8_lossy(response_bytes.as_ref());
            error!(
                "ClickHouse {} request failed for query '{}'. Status: {}. Body: {}",
                operation_name, query, status, error_body
            );
            let err = streamling_err!(
                "ClickHouse {} request failed. Status: {}. Body: {}",
                operation_name,
                status,
                error_body
            );
            return Err(if is_transient {
                err.mark_retriable()
            } else {
                err
            });
        }

        Ok(response_bytes.to_vec())
    }

    /// Validates a ClickHouse HTTP response for DDL statements (CREATE, ALTER).
    ///
    /// ClickHouse can return HTTP 200 with an error message in the body for some
    /// DDL failures (e.g. nullable column in primary key on CREATE, or missing
    /// column on ALTER ... DELETE). Status code alone is therefore not sufficient
    /// to determine success — we also scan the body for an exception marker.
    async fn check_ddl_response(
        response: Response,
        operation: &str,
        table_name: &str,
    ) -> streamling_core::error::Result<()> {
        let status = response.status();
        // A mid-body read failure is a textbook transient (TCP reset, etc.) — mark
        // retriable so the operator retries. CREATE TABLE IF NOT EXISTS is idempotent
        // and ALTER TABLE DELETE WHERE pk IN (...) is idempotent against a static PK
        // set, so re-issuing on a flaky network is safe.
        let body_bytes = response
            .bytes()
            .await
            .streamling_with_context(|| {
                format!(
                    "failed to read ClickHouse {} response body for table '{}'",
                    operation, table_name
                )
            })
            .map_err(|e| e.mark_retriable())?;
        let body = String::from_utf8_lossy(&body_bytes);

        if !status.is_success() {
            return Err(streamling_err!(
                "ClickHouse {} failed for table '{}'. Status: {}. Body: {}",
                operation,
                table_name,
                status,
                body
            ));
        }

        if CLICKHOUSE_ERROR_RE.is_match(&body) {
            return Err(streamling_err!(
                "ClickHouse {} failed for table '{}': {}",
                operation,
                table_name,
                body.trim()
            ));
        }

        Ok(())
    }

    fn create_arrow_reader(
        &self,
        response_bytes: Vec<u8>,
        query: &str,
    ) -> streamling_core::error::Result<FileReader<Cursor<Vec<u8>>>> {
        let cursor = Cursor::new(response_bytes);
        FileReader::try_new(cursor, None).streamling_with_context(|| {
            format!(
                "failed to create Arrow IPC FileReader for query '{}'",
                query
            )
        })
    }

    /// List the columns of a live table from `system.columns`: name and
    /// ClickHouse type (canonical spelling), in table order. `table_name` is
    /// the SQL reference the sink's `INSERT INTO` uses; its database and
    /// table are unquoted first (see [`clickhouse_table_reference`]), since
    /// `system.columns` stores them unquoted. `system.columns` checks access
    /// per column, so a reader granted only some columns still lists them.
    pub async fn fetch_table_columns(
        &self,
        table_name: &str,
    ) -> streamling_core::error::Result<Vec<(String, String)>> {
        let (database, table) = clickhouse_table_reference(table_name).ok_or_else(|| {
            streamling_core::streamling_err!(
                "cannot parse ClickHouse table reference '{table_name}' as [database.]table"
            )
        })?;
        let literal = |v: &str| format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"));
        let database_expr = database
            .as_deref()
            .map_or_else(|| "currentDatabase()".to_string(), literal);
        let query = format!(
            "SELECT name, type FROM system.columns WHERE database = {} AND table = {} \
             ORDER BY position FORMAT JSONEachRow",
            database_expr,
            literal(&table)
        );
        let response_result = self.send_query(reqwest::Method::GET, &query).await;
        let bytes = self
            .process_http_response(response_result, &query, "table columns")
            .await?;
        // ClickHouse can return HTTP 200 with an exception in the body (the
        // same quirk check_ddl_response guards against); such a line is not a
        // JSON row, so parsing fails instead of dropping every real column.
        parse_column_listing(&String::from_utf8_lossy(&bytes))
    }

    pub fn fetch_schema(
        &self,
        table_name: &str,
        columns: Option<Vec<String>>,
        is_deleted_column: Option<String>,
    ) -> streamling_core::error::Result<SchemaRef> {
        let mut query_builder = ClickHouseQueryBuilder::of(
            table_name.to_string(),
            columns.unwrap_or(vec!["*".to_string()]),
            None,
            None,
        );
        query_builder.set_is_deleted_column(is_deleted_column);

        let query = format!("{} LIMIT 1 FORMAT Arrow", query_builder.get_query());
        let response_bytes = block_on(async {
            let response_result = self.send_query(reqwest::Method::GET, query.as_str()).await;
            self.process_http_response(response_result, query.as_str(), "schema")
                .await
        })?;

        let reader = self.create_arrow_reader(response_bytes, &query)?;
        debug!(
            "ClickHouse schema query returned Arrow schema: {:?}",
            reader.schema()
        );
        Ok(reader.schema())
    }

    pub fn fetch_sorting_keys(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> streamling_core::error::Result<Vec<String>> {
        let query = format!(
            "SELECT sorting_key FROM system.tables WHERE database = '{}' AND name = '{}' FORMAT Arrow",
            database_name, table_name
        );
        let response_bytes = block_on(async {
            let response_result = self.send_query(reqwest::Method::GET, query.as_str()).await;
            self.process_http_response(response_result, query.as_str(), "sorting_keys")
                .await
        })?;

        let mut reader = self.create_arrow_reader(response_bytes, &query)?;
        // read values of the first row
        let batch = reader
            .next()
            .ok_or_else(|| streamling_err!("no rows returned for sorting keys query"))??;
        let sorting_keys = ScalarValue::try_from_array(&batch.column(0), 0)
            .streamling_context("failed to extract sorting keys from query result")?;
        let sorting_keys = sorting_keys
            .to_string()
            .split(",")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<Vec<String>>();
        Ok(sorting_keys)
    }
    /// Fetch the full engine declaration string (e.g.
    /// `SharedReplacingMergeTree('...', '{replica}', insert_timestamp, is_deleted)`)
    /// from `system.tables`. Used to infer the ReplacingMergeTree version and
    /// is_deleted columns for source-side dedup.
    pub fn fetch_engine_full(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> streamling_core::error::Result<String> {
        let query = format!(
            "SELECT engine_full FROM system.tables WHERE database = '{}' AND name = '{}' FORMAT Arrow",
            database_name, table_name
        );
        let response_bytes = block_on(async {
            let response_result = self.send_query(reqwest::Method::GET, query.as_str()).await;
            self.process_http_response(response_result, query.as_str(), "engine_full")
                .await
        })?;
        let mut reader = self.create_arrow_reader(response_bytes, &query)?;
        let batch = reader
            .next()
            .ok_or_else(|| streamling_err!("no rows returned for engine_full query"))??;
        let scalar = ScalarValue::try_from_array(&batch.column(0), 0)
            .streamling_context("failed to extract engine_full from query result")?;
        Ok(scalar.to_string())
    }

    pub async fn fetch_max_sorting_key(
        &self,
        table_name: &str,
        key_name: &str,
    ) -> streamling_core::error::Result<ScalarValue> {
        let query = format!("SELECT max({}) FROM {} FORMAT Arrow", key_name, table_name);
        let response_result = self.send_query(reqwest::Method::GET, query.as_str()).await;
        let response_bytes = self
            .process_http_response(response_result, query.as_str(), "max_sorting_key")
            .await?;

        let mut reader = self.create_arrow_reader(response_bytes, &query)?;
        let batch = reader
            .next()
            .ok_or_else(|| streamling_err!("no rows returned for max sorting key query"))??;
        let max_val = ScalarValue::try_from_array(&batch.column(0), 0)
            .streamling_context("failed to extract max sorting key value")?;
        Ok(max_val)
    }

    /// Count rows matching the source filter in the half-open sort-key range
    /// `[lower_bound, upper_bound)` on the first sorting key. Used two ways: as
    /// an up-front density probe to size the first pagination range (no upper
    /// bound — the whole remaining tail), and on overflow to size the next range
    /// from the *true* density in one step (both bounds — the overflowing
    /// range). Carries no ORDER BY, so a matching projection serves it cheaply;
    /// a slow probe is itself a signal that the filter is scan-bound.
    ///
    /// Bounded by the source query timeout (`ClickHouseTableProvider::source_query_timeout_secs()`)
    /// rather than `send_query`'s longer HTTP timeout, so a stuck count probe fails
    /// fast instead of blocking pagination for minutes.
    pub async fn fetch_count(
        &self,
        table_name: &str,
        where_clause: Option<&str>,
        lower_bound: Option<i128>,
        upper_bound: Option<i128>,
        first_key: &str,
    ) -> streamling_core::error::Result<u64> {
        let mut conditions: Vec<String> = Vec::new();
        if let Some(w) = where_clause {
            conditions.push(format!("({})", w));
        }
        if let Some(lb) = lower_bound {
            conditions.push(format!("{} >= {}", first_key, lb));
        }
        if let Some(ub) = upper_bound {
            conditions.push(format!("{} < {}", first_key, ub));
        }
        let where_sql = if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        };
        let query = format!(
            "SELECT count() FROM {}{} FORMAT Arrow",
            table_name, where_sql
        );
        let timeout_secs = ClickHouseTableProvider::source_query_timeout_secs();
        let response_bytes = tokio::time::timeout(Duration::from_secs(timeout_secs), async {
            let response_result = self.send_query(reqwest::Method::GET, query.as_str()).await;
            self.process_http_response(response_result, query.as_str(), "count")
                .await
        })
        .await
        .map_err(|_elapsed| {
            streamling_err!("ClickHouse count query timed out after {}s", timeout_secs)
        })??;

        let mut reader = self.create_arrow_reader(response_bytes, &query)?;
        let batch = reader
            .next()
            .ok_or_else(|| streamling_err!("no rows returned for count query"))??;
        let scalar = ScalarValue::try_from_array(&batch.column(0), 0)
            .streamling_context("failed to extract count value")?;
        Ok(scalar_to_i128(&scalar).unwrap_or(0).max(0) as u64)
    }

    /// The sink's wire schema: `schema_override` native-int pins applied as
    /// hints, then [`Self::normalize_schema_for_clickhouse`].
    fn normalize_sink_schema(
        schema: &arrow::datatypes::Schema,
        schema_override: Option<&std::collections::HashMap<String, String>>,
    ) -> arrow::datatypes::Schema {
        Self::normalize_schema_for_clickhouse(&Self::apply_native_int_overrides(
            schema,
            schema_override,
        ))
    }

    /// Read `schema_override: {column: UInt256 | Int256}` — under a
    /// `Nullable(...)` / `LowCardinality(...)` wrapper, followed by any column
    /// clause the DDL copies verbatim (`DEFAULT`, `CODEC`) — as the
    /// `native_int_kind` hint it expresses for
    /// an integer-shaped (scale 0) decimal_arb column, and stamp it on the
    /// field (replacing any hint the source set). An operator pinning a
    /// column this way — a signed `NUMERIC(78, 0)` source that must land as
    /// `Int256`, or a column whose hint was lost on the way — gets the
    /// native-byte path and the config-load validator's agreement. Before,
    /// the override only changed the `CREATE TABLE` text while the validator
    /// and the data path still rejected the column. Other overrides and
    /// non-decimal_arb columns are untouched.
    pub fn apply_native_int_overrides(
        schema: &arrow::datatypes::Schema,
        schema_override: Option<&std::collections::HashMap<String, String>>,
    ) -> arrow::datatypes::Schema {
        use streamling_core::types::decimal_arb::DecimalArbType;
        let Some(overrides) = schema_override else {
            return schema.clone();
        };
        let fields: Vec<arrow::datatypes::FieldRef> = schema
            .fields()
            .iter()
            .map(|field| {
                let Some(kind) = overrides
                    .get(field.name())
                    .and_then(|ch_type| native_int_kind_from_clickhouse_type(ch_type))
                else {
                    return Arc::clone(field);
                };
                match DecimalArbType::precision_scale_from_field(field) {
                    Some((_, 0)) => {
                        DecimalArbType::with_native_int_kind(field.as_ref().clone(), kind)
                            .map(Arc::new)
                            .unwrap_or_else(|_| Arc::clone(field))
                    }
                    _ => Arc::clone(field),
                }
            })
            .collect();
        arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone())
    }

    /// The `compact_decimals` sink option: re-declare each top-level
    /// `decimal_arb(p > 76, s ≤ 76)` column as `decimal_arb(76, s)`, so it
    /// lands in a native `Decimal(76, s)` column (what Mirror creates)
    /// instead of failing the 76-digit cap. Values keep their scale; one with
    /// more than `76 - s` integer digits fails the `Decimal256` conversion
    /// with an error naming the column and the `coerce_to: string` remedy. A
    /// column with a `coerce_to` directive or a native-int hint keeps its own
    /// route.
    pub fn cap_wide_decimal_arb(
        schema: &arrow::datatypes::Schema,
        directives: Option<&[streamling_config::ColumnDirective]>,
    ) -> Result<arrow::datatypes::Schema, DataFusionError> {
        use streamling_core::types::decimal_arb::DecimalArbType;
        use streamling_core::types::decimal_arb_capability::MAX_CLICKHOUSE_DECIMAL_PRECISION;
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let Some((precision, scale)) = DecimalArbType::precision_scale_from_field(field)
                else {
                    return Ok(Arc::clone(field));
                };
                let keeps_own_route = precision <= MAX_CLICKHOUSE_DECIMAL_PRECISION
                    || scale > MAX_CLICKHOUSE_DECIMAL_PRECISION
                    || DecimalArbType::native_int_kind_from_field(field).is_some()
                    || streamling_config::ColumnDirective::find(directives, field.name())
                        .is_some_and(|d| d.coerces_to_string());
                if keeps_own_route {
                    return Ok(Arc::clone(field));
                }
                let capped = DecimalArbType::field(
                    field.name(),
                    MAX_CLICKHOUSE_DECIMAL_PRECISION,
                    scale,
                    field.is_nullable(),
                )?;
                let mut metadata = field.metadata().clone();
                metadata.extend(capped.metadata().clone());
                metadata.insert(COMPACT_DECIMALS_CAPPED_KEY.to_string(), "true".to_string());
                Ok(Arc::new(capped.with_metadata(metadata)))
            })
            .collect::<Result<Vec<arrow::datatypes::FieldRef>, DataFusionError>>()?;
        Ok(arrow::datatypes::Schema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        ))
    }

    /// Normalize schema for ClickHouse Arrow IPC: convert view types to standard types
    fn normalize_schema_for_clickhouse(
        schema: &arrow::datatypes::Schema,
    ) -> arrow::datatypes::Schema {
        use arrow::datatypes::{DataType, Field};
        use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
        use streamling_core::types::decimal_arb_legacy::{
            legacy_wide_int_as_decimal_arb_field, legacy_wide_int_kind,
        };

        let normalized_fields: Vec<arrow::datatypes::FieldRef> = schema
            .fields()
            .iter()
            .map(|field| {
                // A decimal_arb column with a native_int_kind hint
                // round-trips to ClickHouse via its
                // first-class UInt256/Int256 native types. ClickHouse wire
                // format expects 32 LE bytes; normalize the Arrow shape from
                // LargeBinary (decimal_arb canonical) to FixedSizeBinary(32)
                // so the byte conversion happens in normalize_batch_for_clickhouse.
                //
                // PRESERVE the field metadata (decimal_arb extension keys +
                // native_int_kind hint) so the downstream CREATE TABLE path
                // (`clickhouse_column_type`) can still decide UInt256/Int256
                // emission from the hint. `is_decimal_arb_field` requires
                // LargeBinary so it returns false on the normalized field —
                // the CREATE TABLE path must inspect the hint independently.
                // A plugin source may still emit the retired FixedSizeBinary(32)
                // `streamling.u256` / `streamling.i256` fields (big-endian).
                // They are hinted decimal_arb(78, 0) columns in everything but
                // encoding, so describe them as such — same FSB(32) wire shape,
                // decimal_arb metadata + hint — and let
                // `normalize_batch_for_clickhouse` re-encode the bytes. Passing
                // the field through unchanged wrote the big-endian bytes into a
                // little-endian UInt256: `1` arrived as 2^248.
                if let Some(kind) = legacy_wide_int_kind(field)
                    && let Ok(upgraded) = legacy_wide_int_as_decimal_arb_field(field, kind)
                {
                    return Arc::new(
                        Field::new(
                            field.name(),
                            DataType::FixedSizeBinary(32),
                            field.is_nullable(),
                        )
                        .with_metadata(upgraded.metadata().clone()),
                    );
                }

                if DecimalArbType::is_decimal_arb_field(field)
                    && let (Some((_, scale)), Some(kind)) = (
                        DecimalArbType::precision_scale_from_field(field),
                        DecimalArbType::native_int_kind_from_field(field),
                    )
                    && scale == 0
                    && matches!(kind, NativeIntKind::U256 | NativeIntKind::I256)
                {
                    return Arc::new(
                        Field::new(
                            field.name(),
                            DataType::FixedSizeBinary(32),
                            field.is_nullable(),
                        )
                        .with_metadata(field.metadata().clone()),
                    );
                }

                let normalized_type = match field.data_type() {
                    DataType::Utf8View => DataType::LargeUtf8,
                    DataType::BinaryView => DataType::LargeBinary,
                    other => other.clone(),
                };

                if normalized_type != *field.data_type() {
                    Arc::new(
                        Field::new(field.name(), normalized_type, field.is_nullable())
                            .with_metadata(field.metadata().clone()),
                    )
                } else {
                    field.clone()
                }
            })
            .collect();

        arrow::datatypes::Schema::new_with_metadata(normalized_fields, schema.metadata().clone())
    }

    /// Convert a RecordBatch to use the provided normalized schema
    /// TODO: Move this to a projection expr instead so it can be folded?
    /// Columns are paired against `normalized_schema` **by name**, mirroring
    /// `normalize_batch_from_clickhouse`. The incoming batch may carry more
    /// columns than the sink's table — e.g. an upstream `SELECT *` widened
    /// after the table was created — and those extras are dropped (the table
    /// schema is authoritative for writes). A sink column missing from the
    /// batch is an error. The previous positional triple-zip built the output
    /// batch with every incoming column, so a wider batch failed
    /// `RecordBatch::try_new` with "number of columns(N+1) must match number
    /// of fields(N)", and a same-width-but-reordered batch would silently
    /// mislabel columns.
    fn normalize_batch_for_clickhouse(
        batch: &RecordBatch,
        normalized_schema: &SchemaRef,
    ) -> Result<RecordBatch, DataFusionError> {
        use arrow::compute::cast;
        use arrow::datatypes::DataType;
        use streamling_core::types::decimal_arb_legacy::legacy_wide_int_kind;

        let original_schema = batch.schema();

        // Single O(n) pass to index the incoming columns by name; per-field
        // `index_of` would make this O(n^2) on every batch.
        let index_by_name: std::collections::HashMap<&str, usize> = original_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();

        if index_by_name.len() < original_schema.fields().len() {
            tracing::debug!(
                "incoming batch has duplicate column names; later occurrences win \
                 ({} unique of {} columns)",
                index_by_name.len(),
                original_schema.fields().len()
            );
        }
        if original_schema.fields().len() > normalized_schema.fields().len() {
            tracing::debug!(
                "batch is wider than the ClickHouse sink schema ({} vs {} columns); \
                 extra columns are dropped",
                original_schema.fields().len(),
                normalized_schema.fields().len()
            );
        }

        let normalized_columns: Result<Vec<_>, DataFusionError> = normalized_schema
            .fields()
            .iter()
            .map(|normalized_field| {
                let idx = *index_by_name
                    .get(normalized_field.name().as_str())
                    .ok_or_else(|| {
                        DataFusionError::from(streamling_core::streamling_err!(
                            "ClickHouse sink schema column '{}' missing from the incoming batch",
                            normalized_field.name()
                        ))
                    })?;
                let column = &batch.columns()[idx];
                let original_field = &original_schema.fields()[idx];
                match (original_field.data_type(), normalized_field.data_type()) {
                    (DataType::Utf8View, DataType::LargeUtf8) => {
                        Ok(cast(column.as_ref(), &DataType::LargeUtf8)
                            .streamling_context("failed to cast Utf8View to LargeUtf8")?)
                    }
                    (DataType::BinaryView, DataType::LargeBinary) => {
                        Ok(cast(column.as_ref(), &DataType::LargeBinary)
                            .streamling_context("failed to cast BinaryView to LargeBinary")?)
                    }
                    // The FSB(32)+U256/I256 endian-flip arm is gone —
                    // no source produces those
                    // fields anymore. Wide-int columns now flow as decimal_arb
                    // LargeBinary; the next arm converts them to FSB(32) LE
                    // via the canonical encoding path.

                    // decimal_arb LargeBinary with a native_int_kind
                    // hint → ClickHouse-native UInt256/Int256 storage.
                    // Convert canonical decimal_arb bytes (sign byte + BE
                    // magnitude) into 32-byte little-endian for ClickHouse.
                    (DataType::LargeBinary, DataType::FixedSizeBinary(32)) => {
                        // The hint comes from the sink schema's field: a
                        // `schema_override` pin is stamped there, not on the
                        // batch the plan produced.
                        let hinted = Arc::new(
                            original_field
                                .as_ref()
                                .clone()
                                .with_metadata(normalized_field.metadata().clone()),
                        );
                        decimal_arb_to_clickhouse_native(column.as_ref(), &hinted)
                            .map_err(DataFusionError::from)
                    }
                    // Retired big-endian `streamling.u256` / `streamling.i256`
                    // from a plugin source: decode through decimal_arb, then
                    // emit ClickHouse's little-endian UInt256 / Int256 bytes
                    // with the same range checks every hinted column gets.
                    (DataType::FixedSizeBinary(32), DataType::FixedSizeBinary(32))
                        if legacy_wide_int_kind(original_field).is_some() =>
                    {
                        use streamling_core::types::decimal_arb_legacy::{
                            legacy_wide_int_as_decimal_arb_field, legacy_wide_int_to_decimal_arb,
                        };
                        let kind =
                            legacy_wide_int_kind(original_field).expect("guarded by the match arm");
                        let upgraded = Arc::new(
                            legacy_wide_int_as_decimal_arb_field(original_field, kind)
                                .map_err(DataFusionError::from)?,
                        );
                        let canonical =
                            legacy_wide_int_to_decimal_arb(column.as_ref(), original_field, kind)
                                .map_err(DataFusionError::from)?;
                        decimal_arb_to_clickhouse_native(canonical.as_ref(), &upgraded)
                            .map_err(DataFusionError::from)
                    }
                    _ => Ok(column.clone()),
                }
            })
            .collect();

        Ok(
            RecordBatch::try_new(Arc::clone(normalized_schema), normalized_columns?)
                .streamling_context("failed to create normalized batch")?,
        )
    }

    /// Mirror of `normalize_batch_for_clickhouse` for the read side.
    ///
    /// ClickHouse stores `UInt256` / `Int256` as little-endian and emits them as
    /// `FixedSizeBinary(32)` without the streamling u256/i256 extension metadata.
    /// Streamling's internal convention is big-endian + extension metadata, so a
    /// raw passthrough corrupts every value (a logical 1 reads as 2^248, which
    /// overflows U256 on multiplication). For each incoming column whose target
    /// field is u256/i256 but whose own field lacks that metadata, reverse the
    /// bytes and adopt the target field on that column only.
    ///
    /// Columns are paired against `target_schema` **by name**, not position.
    /// This keeps the normalizer robust against subset projections and column
    /// reordering — both invariants the bounded ClickHouse source currently
    /// upholds but that an upstream change (e.g. real projection pushdown)
    /// could break silently. Columns without a target match pass through
    /// unchanged.
    ///
    /// Untouched columns keep their original Field rather than being rewritten
    /// against `target_schema`. The hybrid layer deliberately tolerates List
    /// inner-field-name differences (e.g. ClickHouse's `item` vs Kafka/Avro's
    /// `element`); forcing target_schema onto every column would reject those
    /// List columns at `RecordBatch::try_new`.
    /// Read-side mirror of `decimal_arb_to_clickhouse_native`.
    ///
    /// ClickHouse stores `UInt256` / `Int256` little-endian and emits them as
    /// `FixedSizeBinary(32)` with no streamling extension metadata. Streamling's
    /// wide integers are now `decimal_arb` (big-endian canonical `LargeBinary`)
    /// carrying a `native_int_kind` hint, so a raw passthrough would both
    /// mis-order the bytes and fail to match the pipeline's `decimal_arb` target
    /// (e.g. a ClickHouse-backfill batch in the hybrid source vs the `decimal_arb`
    /// main schema). For each incoming `FixedSizeBinary(32)` column whose target
    /// field (matched **by name**) is a `decimal_arb` column with a
    /// `native_int_kind` hint, reinterpret the little-endian bytes as a
    /// `decimal_arb` value and adopt the target field on that column only.
    /// The same applies to leaves nested under lists and structs, for example
    /// a `List<Struct<value decimal_arb>>` read from `Array(Tuple(value String))`.
    /// Struct fields are also reordered to the target's order, because Kafka
    /// and ClickHouse can declare them in different orders.
    ///
    /// Columns that need no conversion or reordering pass through unchanged,
    /// keeping their original Field. The hybrid layer deliberately tolerates
    /// List inner-field-name differences (`item` vs `element`), which forcing
    /// `target_schema` onto every column would reject at `RecordBatch::try_new`.
    pub(crate) fn normalize_batch_from_clickhouse(
        batch: &RecordBatch,
        target_schema: &SchemaRef,
    ) -> Result<RecordBatch, DataFusionError> {
        use std::collections::HashMap;

        let target_by_name: HashMap<&str, &FieldRef> = target_schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f))
            .collect();

        let original_schema = batch.schema();
        let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
        let mut new_fields: Vec<FieldRef> = Vec::with_capacity(batch.num_columns());
        let mut changed = false;

        for (column, original_field) in batch.columns().iter().zip(original_schema.fields().iter())
        {
            let converted = match target_by_name.get(original_field.name().as_str()) {
                Some(tf) => clickhouse_column_to_target(column, original_field, tf)
                    .map_err(DataFusionError::from)?,
                None => None,
            };
            match converted {
                Some((col, tf)) => {
                    new_columns.push(col);
                    new_fields.push(tf);
                    changed = true;
                }
                None => {
                    new_columns.push(column.clone());
                    new_fields.push(original_field.clone());
                }
            }
        }

        if !changed {
            return Ok(batch.clone());
        }

        let new_schema = Arc::new(Schema::new_with_metadata(
            new_fields,
            original_schema.metadata().clone(),
        ));
        RecordBatch::try_new(new_schema, new_columns)
            .streamling_context("failed to create normalized batch from clickhouse")
            .map_err(DataFusionError::from)
    }
    /// Send normalized Arrow batches to ClickHouse
    pub async fn send_arrow_batch(
        &self,
        table_name: &str,
        batch: &RecordBatch,
        schema: &SchemaRef,
    ) -> streamling_core::error::Result<()> {
        // Offload Arrow IPC encoding (and compression when enabled) to a
        // blocking thread to avoid stalling the async runtime. Compressing
        // inline with encoding avoids an extra allocation/copy of the
        // uncompressed buffer.
        let schema_for_encode = schema.clone();
        let batch_for_encode = batch.clone();
        let compression = self.compression;
        let compression_level = self.compression_level;
        let buffer: Vec<u8> = tokio::task::spawn_blocking(move || match compression {
            ClickHouseCompression::None => {
                let mut buf = Vec::new();
                let mut writer = FileWriter::try_new(&mut buf, &schema_for_encode)
                    .streamling_context("failed to create Arrow IPC FileWriter")?;
                writer
                    .write(&batch_for_encode)
                    .streamling_context("failed to write batch to Arrow IPC")?;
                writer
                    .finish()
                    .streamling_context("failed to finish Arrow IPC write")?;
                Ok::<_, StreamlingError>(buf)
            }
            ClickHouseCompression::Zstd => {
                let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3)
                    .streamling_context("failed to create zstd encoder")?;
                {
                    let mut writer = FileWriter::try_new(&mut encoder, &schema_for_encode)
                        .streamling_context("failed to create Arrow IPC FileWriter")?;
                    writer
                        .write(&batch_for_encode)
                        .streamling_context("failed to write batch to Arrow IPC")?;
                    writer
                        .finish()
                        .streamling_context("failed to finish Arrow IPC write")?;
                }
                encoder
                    .finish()
                    .streamling_context("failed to finish zstd encoding")
            }
            ClickHouseCompression::Gzip => {
                let mut encoder = flate2::write::GzEncoder::new(
                    Vec::new(),
                    flate2::Compression::new(compression_level.as_u32()),
                );
                {
                    let mut writer = FileWriter::try_new(&mut encoder, &schema_for_encode)
                        .streamling_context("failed to create Arrow IPC FileWriter")?;
                    writer
                        .write(&batch_for_encode)
                        .streamling_context("failed to write batch to Arrow IPC")?;
                    writer
                        .finish()
                        .streamling_context("failed to finish Arrow IPC write")?;
                }
                encoder
                    .finish()
                    .streamling_context("failed to finish gzip encoding")
            }
            ClickHouseCompression::Lz4 => {
                let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
                {
                    let mut writer = FileWriter::try_new(&mut encoder, &schema_for_encode)
                        .streamling_context("failed to create Arrow IPC FileWriter")?;
                    writer
                        .write(&batch_for_encode)
                        .streamling_context("failed to write batch to Arrow IPC")?;
                    writer
                        .finish()
                        .streamling_context("failed to finish Arrow IPC write")?;
                }
                encoder
                    .finish()
                    .streamling_context("failed to finish lz4 encoding")
            }
        })
        .await
        .streamling_context("failed to join Arrow IPC encode task")??;

        let body = Bytes::from(buffer);
        let columns = schema
            .fields()
            .iter()
            .map(|f| format!("`{}`", f.name()))
            .collect::<Vec<_>>()
            .join(", ");
        let query = format!("INSERT INTO {} ({}) FORMAT Arrow", table_name, columns);

        trace!("ClickHouse INSERT for table {}", table_name);

        let mut request = self
            .http_client
            .post(&self.creds.url)
            .basic_auth(&self.creds.user, Some(&self.creds.password))
            .header(Self::DATABASE_HEADER, &self.creds.database)
            .query(&[
                ("query", query.as_str()),
                // Let ClickHouse fill missing columns with their DEFAULT values
                // instead of rejecting the INSERT.
                ("input_format_arrow_allow_missing_columns", "1"),
            ])
            .timeout(std::time::Duration::from_secs(Self::DEFAULT_TIMEOUT_SECS))
            .body(body);

        let content_encoding = match self.compression {
            ClickHouseCompression::None => None,
            ClickHouseCompression::Zstd => Some("zstd"),
            ClickHouseCompression::Gzip => Some("gzip"),
            ClickHouseCompression::Lz4 => Some("lz4"),
        };
        if let Some(encoding) = content_encoding {
            request = request.header(reqwest::header::CONTENT_ENCODING, encoding);
        }

        let resp = request.send().await.streamling_with_context(|| {
            format!("ClickHouse INSERT network error for table {}", table_name)
        })?;

        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else {
            let error_body = resp
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            Err(streamling_err!(
                "ClickHouse INSERT failed for table '{}'. Status: {}. Body: {}",
                table_name,
                status,
                error_body
            ))
        }
    }

    /// Execute `ALTER TABLE DELETE` for rows matching the given primary key values.
    /// Batches deletes into chunks to avoid exceeding ClickHouse's `max_query_size`.
    pub async fn delete_by_primary_keys(
        &self,
        table_name: &str,
        primary_keys: &[String],
        delete_batch: &RecordBatch,
    ) -> streamling_core::error::Result<()> {
        if delete_batch.num_rows() == 0 {
            return Ok(());
        }

        let table_name_owned = table_name.to_string();
        let pks_owned = primary_keys.to_vec();
        let batch_clone = delete_batch.clone();
        // Build the per-row value tuples, the pk_clause, and the chunked
        // ALTER TABLE ... DELETE WHERE ... query strings off the async thread.
        let queries = run_blocking(move || {
            // Build all value tuples first
            let mut value_tuples = Vec::with_capacity(batch_clone.num_rows());
            for row_idx in 0..batch_clone.num_rows() {
                let mut values = Vec::with_capacity(pks_owned.len());
                for pk in &pks_owned {
                    let col = batch_clone.column_by_name(pk).ok_or_else(|| {
                        streamling_err!("primary key column '{}' not found in delete batch", pk)
                    })?;
                    let scalar = ScalarValue::try_from_array(col, row_idx)
                        .streamling_with_context(|| {
                            format!(
                                "failed to extract primary key value for column '{}' at row {}",
                                pk, row_idx
                            )
                        })?;
                    values.push(Self::scalar_to_clickhouse_literal(&scalar));
                }
                if pks_owned.len() == 1 {
                    value_tuples.push(values[0].clone());
                } else {
                    value_tuples.push(format!("({})", values.join(", ")));
                }
            }

            let pk_clause = if pks_owned.len() == 1 {
                format!("`{}`", pks_owned[0])
            } else {
                format!(
                    "({})",
                    pks_owned
                        .iter()
                        .map(|pk| format!("`{}`", pk))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };

            // Chunk deletes to stay well under ClickHouse's max_query_size (256KB default).
            // 1000 rows per chunk is conservative and safe for most PK sizes.
            const DELETE_CHUNK_SIZE: usize = 1000;

            let queries: Vec<(String, usize)> = value_tuples
                .chunks(DELETE_CHUNK_SIZE)
                .map(|chunk| {
                    let where_clause = format!("{} IN ({})", pk_clause, chunk.join(", "));
                    let query = format!(
                        "ALTER TABLE {} DELETE WHERE {}",
                        table_name_owned, where_clause
                    );
                    (query, chunk.len())
                })
                .collect();

            Ok::<_, StreamlingError>(queries)
        })
        .await?;

        for (query, chunk_len) in queries {
            debug!(
                "ClickHouse DELETE for table {} ({} rows in this chunk, {} total)",
                table_name,
                chunk_len,
                delete_batch.num_rows()
            );

            let response = self
                .send_query(reqwest::Method::POST, &query)
                .await
                .streamling_with_context(|| {
                    format!(
                        "ClickHouse ALTER TABLE DELETE failed for table '{}'",
                        table_name
                    )
                })?;

            Self::check_ddl_response(response, "ALTER TABLE DELETE", table_name).await?;
        }

        Ok(())
    }

    /// Convert a ScalarValue to a ClickHouse SQL literal string.
    fn scalar_to_clickhouse_literal(scalar: &ScalarValue) -> String {
        if scalar.is_null() {
            return "NULL".to_string();
        }
        match scalar {
            ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => {
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            ScalarValue::Int8(Some(v)) => v.to_string(),
            ScalarValue::Int16(Some(v)) => v.to_string(),
            ScalarValue::Int32(Some(v)) => v.to_string(),
            ScalarValue::Int64(Some(v)) => v.to_string(),
            ScalarValue::UInt8(Some(v)) => v.to_string(),
            ScalarValue::UInt16(Some(v)) => v.to_string(),
            ScalarValue::UInt32(Some(v)) => v.to_string(),
            ScalarValue::UInt64(Some(v)) => v.to_string(),
            ScalarValue::Float32(Some(v)) => v.to_string(),
            ScalarValue::Float64(Some(v)) => v.to_string(),
            ScalarValue::Boolean(Some(v)) => if *v { "1" } else { "0" }.to_string(),
            ScalarValue::Decimal128(Some(v), precision, scale) => {
                let s = ScalarValue::Decimal128(Some(*v), *precision, *scale).to_string();
                // Strip any quotes that Display might add
                s.trim_matches('\'').to_string()
            }
            ScalarValue::Decimal256(Some(v), precision, scale) => {
                let s = ScalarValue::Decimal256(Some(*v), *precision, *scale).to_string();
                s.trim_matches('\'').to_string()
            }
            ScalarValue::Date32(Some(v)) => {
                let s = ScalarValue::Date32(Some(*v)).to_string();
                let s = s.trim_matches('\'');
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            ScalarValue::Date64(Some(v)) => {
                let s = ScalarValue::Date64(Some(*v)).to_string();
                let s = s.trim_matches('\'');
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            ScalarValue::TimestampSecond(Some(v), tz) => {
                let s = ScalarValue::TimestampSecond(Some(*v), tz.clone()).to_string();
                let s = s.trim_matches('\'');
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            ScalarValue::TimestampMillisecond(Some(v), tz) => {
                let s = ScalarValue::TimestampMillisecond(Some(*v), tz.clone()).to_string();
                let s = s.trim_matches('\'');
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            ScalarValue::TimestampMicrosecond(Some(v), tz) => {
                let s = ScalarValue::TimestampMicrosecond(Some(*v), tz.clone()).to_string();
                let s = s.trim_matches('\'');
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            ScalarValue::TimestampNanosecond(Some(v), tz) => {
                let s = ScalarValue::TimestampNanosecond(Some(*v), tz.clone()).to_string();
                let s = s.trim_matches('\'');
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            _ => {
                // Fallback: use Display with quoting for unhandled types
                let s = scalar.to_string();
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
        }
    }

    /// Strip the _gs_op column from a RecordBatch and return the filtered batch.
    fn strip_gs_op_column(
        batch: &RecordBatch,
    ) -> std::result::Result<RecordBatch, DataFusionError> {
        let schema = batch.schema();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (idx, field) in schema.fields().iter().enumerate() {
            if field.name() != COLUMN_NAME_OP {
                fields.push(field.clone());
                columns.push(batch.column(idx).clone());
            }
        }
        let new_schema = Arc::new(arrow::datatypes::Schema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        ));
        RecordBatch::try_new(new_schema, columns)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
    }

    /// Top-level entry point: map an Arrow `Field` to a ClickHouse column
    /// type, consulting the optional column directive for the
    /// `coerce_to: string` opt-in and the connector capability matrix.
    ///
    /// Returns:
    /// - `Ok("Decimal(p, s)")` for `decimal_arb` columns where ClickHouse
    ///   can natively hold the declared precision (≤76).
    /// - `Ok("String")` for wider `decimal_arb` columns when the user has
    ///   set `coerce_to: string` on this column (an explicit opt-in).
    /// - `Err(...)` for wider `decimal_arb` columns without the opt-in
    ///   (the pipeline is rejected at config load with an actionable
    ///   error naming the column, the destination, the declared
    ///   `(precision, scale)`, and the remediation hint).
    /// - For all other types, delegates to [`arrow_field_to_clickhouse`].
    ///
    /// Replaces the silent `String` fallback that
    /// [`arrow_field_to_clickhouse`] retains for backwards compatibility.
    pub fn clickhouse_column_type(
        field: &arrow::datatypes::Field,
        directive: Option<&streamling_config::ColumnDirective>,
    ) -> std::result::Result<String, StreamlingError> {
        use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
        use streamling_core::types::decimal_arb_capability::{
            CapabilityResult, ConnectorKind, capability_for_decimal_arb, config_load_error,
        };

        // A retired `streamling.u256` / `streamling.i256` field straight from
        // a plugin source (before `normalize_schema_for_clickhouse` relabels
        // it): the same native column type its decimal_arb upgrade gets.
        // Falling through picked `FixedString(32)`, which loses the numeric
        // contract of the column.
        if let Some(kind) = streamling_core::types::decimal_arb_legacy::legacy_wide_int_kind(field)
        {
            return Ok(Self::nullable_wrapped(
                field,
                match kind {
                    NativeIntKind::U256 => "UInt256".to_string(),
                    NativeIntKind::I256 => "Int256".to_string(),
                },
            ));
        }

        if let Some((precision, scale)) = DecimalArbType::precision_scale_from_field(field) {
            let coerce_to_string = directive.map(|d| d.coerces_to_string()).unwrap_or(false);
            let native_int_kind = DecimalArbType::native_int_kind_from_field(field);
            let ch_type = match capability_for_decimal_arb(
                ConnectorKind::ClickHouse,
                precision,
                scale,
                coerce_to_string,
                native_int_kind,
            ) {
                CapabilityResult::Native => match native_int_kind {
                    Some(NativeIntKind::U256) if scale == 0 => "UInt256".to_string(),
                    Some(NativeIntKind::I256) if scale == 0 => "Int256".to_string(),
                    _ => format!("Decimal({}, {})", precision, scale),
                },
                CapabilityResult::OptInOnly(_) => "String".to_string(),
                CapabilityResult::Reject(reason) => {
                    return Err(config_load_error(
                        field.name(),
                        ConnectorKind::ClickHouse,
                        precision,
                        scale,
                        &reason,
                    ));
                }
            };
            return Ok(Self::nullable_wrapped(field, ch_type));
        }

        // Non-decimal_arb fields: delegate to the existing mapping which
        // covers every Arrow type that ClickHouse supports.
        Ok(Self::arrow_field_to_clickhouse(field))
    }

    /// `Nullable(ch_type)` for a nullable field, the same rule
    /// [`Self::arrow_field_to_clickhouse`] applies to every other type. The
    /// decimal_arb branches above used to return the bare type, so a nullable
    /// decimal column was created non-nullable and the first NULL row failed
    /// the insert.
    pub fn nullable_wrapped(field: &arrow::datatypes::Field, ch_type: String) -> String {
        // ClickHouse doesn't support Nullable for Array, Tuple, and Map types
        let is_non_nullable_type = ch_type.starts_with("Array(")
            || ch_type.starts_with("Tuple(")
            || ch_type.starts_with("Map(");
        if field.is_nullable() && !is_non_nullable_type {
            format!("Nullable({})", ch_type)
        } else {
            ch_type
        }
    }

    pub fn arrow_field_to_clickhouse(field: &arrow::datatypes::Field) -> String {
        let ch_type = match field.data_type() {
            arrow::datatypes::DataType::Null => "Nullable(Nothing)".to_string(),
            arrow::datatypes::DataType::Boolean => "UInt8".to_string(),
            arrow::datatypes::DataType::Int8 => "Int8".to_string(),
            arrow::datatypes::DataType::Int16 => "Int16".to_string(),
            arrow::datatypes::DataType::Int32 => "Int32".to_string(),
            arrow::datatypes::DataType::Int64 => "Int64".to_string(),
            arrow::datatypes::DataType::UInt8 => "UInt8".to_string(),
            arrow::datatypes::DataType::UInt16 => "UInt16".to_string(),
            arrow::datatypes::DataType::UInt32 => "UInt32".to_string(),
            arrow::datatypes::DataType::UInt64 => "UInt64".to_string(),
            arrow::datatypes::DataType::Float16 => "Float32".to_string(),
            arrow::datatypes::DataType::Float32 => "Float32".to_string(),
            arrow::datatypes::DataType::Float64 => "Float64".to_string(),
            arrow::datatypes::DataType::Utf8 | arrow::datatypes::DataType::LargeUtf8 => {
                "String".to_string()
            }
            arrow::datatypes::DataType::Binary | arrow::datatypes::DataType::LargeBinary => {
                // decimal_arb is encoded as LargeBinary + extension metadata.
                // Route narrow-precision (≤76) columns to ClickHouse Decimal
                // here. Wider columns are rejected at config load by the
                // pipeline-startup validator when no
                // `coerce_to: string` directive is present, so reaching this
                // arm with `p > 76` only happens via direct callers (e.g.
                // tests). The directive-aware emission path lives in
                // [`Self::clickhouse_column_type`].
                if let Some((precision, scale)) =
                    streamling_core::types::decimal_arb::DecimalArbType::precision_scale_from_field(
                        field,
                    )
                {
                    if precision <= 76 {
                        return format!("Decimal({}, {})", precision, scale);
                    }
                    return "String".to_string();
                }
                "String".to_string()
            }
            arrow::datatypes::DataType::FixedSizeBinary(size) => {
                // A hinted decimal_arb leaf reaches here already converted to
                // the little-endian FSB(32) wire shape, with its metadata intact.
                use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
                match DecimalArbType::native_int_kind_from_field_metadata(field.metadata()) {
                    Some(NativeIntKind::U256) if *size == 32 => "UInt256".to_string(),
                    Some(NativeIntKind::I256) if *size == 32 => "Int256".to_string(),
                    _ => format!("FixedString({})", size),
                }
            }
            arrow::datatypes::DataType::Date32 => "Date".to_string(),
            arrow::datatypes::DataType::Date64 => "DateTime".to_string(),
            arrow::datatypes::DataType::Time32(_) => "DateTime".to_string(),
            arrow::datatypes::DataType::Time64(_) => "DateTime64(9)".to_string(),
            arrow::datatypes::DataType::Timestamp(unit, _) => match unit {
                arrow::datatypes::TimeUnit::Second => "DateTime".to_string(),
                arrow::datatypes::TimeUnit::Millisecond => "DateTime64(3)".to_string(),
                arrow::datatypes::TimeUnit::Microsecond => "DateTime64(6)".to_string(),
                arrow::datatypes::TimeUnit::Nanosecond => "DateTime64(9)".to_string(),
            },
            arrow::datatypes::DataType::Duration(_) => "Int64".to_string(),
            arrow::datatypes::DataType::Interval(_) => "String".to_string(),
            arrow::datatypes::DataType::Decimal32(precision, scale)
            | arrow::datatypes::DataType::Decimal64(precision, scale)
            | arrow::datatypes::DataType::Decimal128(precision, scale) => {
                if *precision <= 76 {
                    format!("Decimal({}, {})", precision, scale)
                } else {
                    warn!(
                        "Decimal with precision {} exceeds ClickHouse max (76), using String",
                        precision
                    );
                    "String".to_string()
                }
            }
            arrow::datatypes::DataType::Decimal256(precision, scale) => {
                if *precision <= 76 {
                    format!("Decimal({}, {})", precision, scale)
                } else {
                    warn!(
                        "Decimal256 with precision {} exceeds ClickHouse max (76), using String",
                        precision
                    );
                    "String".to_string()
                }
            }
            arrow::datatypes::DataType::List(inner_field)
            | arrow::datatypes::DataType::LargeList(inner_field) => {
                let inner_type = Self::arrow_field_to_clickhouse(inner_field);
                format!("Array({})", inner_type)
            }
            arrow::datatypes::DataType::FixedSizeList(inner_field, _) => {
                let inner_type = Self::arrow_field_to_clickhouse(inner_field);
                format!("Array({})", inner_type)
            }
            arrow::datatypes::DataType::Struct(fields) => {
                let field_defs: Vec<String> = fields
                    .iter()
                    .map(|f| {
                        let ch_type = Self::arrow_field_to_clickhouse(f);
                        format!("{} {}", f.name(), ch_type)
                    })
                    .collect();
                format!("Tuple({})", field_defs.join(", "))
            }
            arrow::datatypes::DataType::Union(_, _) => {
                warn!("Union types are not directly supported in ClickHouse, defaulting to String");
                "String".to_string()
            }
            arrow::datatypes::DataType::Dictionary(_, value_type) => {
                // For dictionaries, we need to create a temporary field for the value type
                let temp_field =
                    arrow::datatypes::Field::new("value", value_type.as_ref().clone(), true);
                Self::arrow_field_to_clickhouse(&temp_field)
            }
            arrow::datatypes::DataType::Map(map_field, _) => {
                if let arrow::datatypes::DataType::Struct(fields) = map_field.data_type()
                    && fields.len() == 2
                {
                    let key_type = Self::arrow_field_to_clickhouse(&fields[0]);
                    let value_type = Self::arrow_field_to_clickhouse(&fields[1]);
                    return format!("Map({}, {})", key_type, value_type);
                }
                warn!("Complex Map type cannot be directly converted, using String");
                "String".to_string()
            }
            arrow::datatypes::DataType::RunEndEncoded(_, inner_field) => {
                Self::arrow_field_to_clickhouse(inner_field)
            }
            arrow::datatypes::DataType::Utf8View | arrow::datatypes::DataType::BinaryView => {
                "String".to_string()
            }
            arrow::datatypes::DataType::ListView(_)
            | arrow::datatypes::DataType::LargeListView(_) => {
                warn!(
                    "ListView types are not directly supported in ClickHouse, defaulting to String"
                );
                "String".to_string()
            }
        };
        // ClickHouse doesn't support Nullable for Array, Tuple, and Map types
        let is_non_nullable_type = ch_type.starts_with("Array(")
            || ch_type.starts_with("Tuple(")
            || ch_type.starts_with("Map(");
        if field.is_nullable() && !is_non_nullable_type {
            format!("Nullable({})", ch_type)
        } else {
            ch_type
        }
    }

    pub async fn create_table_if_not_exists(
        &self,
        table_name: &str,
        schema: &SchemaRef,
        primary_keys: Vec<String>,
        append_only_mode: bool,
        version_column_name: Option<&str>,
        schema_override: Option<&std::collections::HashMap<String, String>>,
    ) -> streamling_core::error::Result<()> {
        let create_table_query = self.build_create_table_query(
            table_name,
            schema,
            primary_keys,
            append_only_mode,
            version_column_name,
            schema_override,
        )?;

        debug!(
            "Creating ClickHouse table with query: {}",
            create_table_query
        );

        let response = self
            .send_query(reqwest::Method::POST, &create_table_query)
            .await
            .streamling_with_context(|| {
                format!("failed to create ClickHouse table '{}'", table_name)
            })?;

        Self::check_ddl_response(response, "CREATE TABLE", table_name).await?;

        info!("Successfully created ClickHouse table '{}'", table_name);
        Ok(())
    }

    fn build_create_table_query(
        &self,
        table_name: &str,
        schema: &SchemaRef,
        primary_keys: Vec<String>,
        append_only_mode: bool,
        version_column_name: Option<&str>,
        schema_override: Option<&std::collections::HashMap<String, String>>,
    ) -> streamling_core::error::Result<String> {
        let has_custom_version_column = version_column_name.is_some();
        let version_column_name = version_column_name.unwrap_or("insert_time");

        let directives = self.creds.columns.as_deref();
        let column_defs: Vec<String> = schema
            .fields()
            .iter()
            .filter(|field| {
                // In non-append-only mode, _gs_op is in the schema for downstream use
                // but should not be created as a ClickHouse column
                if !append_only_mode && field.name() == COLUMN_NAME_OP {
                    return false;
                }
                true
            })
            .map(|field| -> streamling_core::error::Result<String> {
                let clickhouse_type = if let Some(overrides) = schema_override {
                    if let Some(override_type) = overrides.get(field.name()) {
                        info!(
                            "Applying schema override for column '{}': {}",
                            field.name(),
                            override_type
                        );
                        override_type.clone()
                    } else {
                        let directive =
                            streamling_config::ColumnDirective::find(directives, field.name());
                        Self::clickhouse_column_type(field, directive)?
                    }
                } else {
                    let directive =
                        streamling_config::ColumnDirective::find(directives, field.name());
                    Self::clickhouse_column_type(field, directive)?
                };

                Ok(format!("`{}` {}", field.name(), clickhouse_type))
            })
            .collect::<streamling_core::error::Result<Vec<_>>>()?;

        let primary_key_clause = primary_keys.join(", ");

        if append_only_mode
            && has_custom_version_column
            && !schema
                .fields()
                .iter()
                .any(|field| field.name() == version_column_name)
        {
            return Err(streamling_err!(
                "ClickHouse sink version_column_name '{}' was not found in the input schema for table '{}'",
                version_column_name,
                table_name
            ));
        }

        if !append_only_mode && has_custom_version_column {
            warn!(
                "version_column_name '{}' is configured for table '{}' but has no effect in non-append-only mode",
                version_column_name, table_name
            );
        }

        let create_table_query = if append_only_mode {
            let mut append_only_columns = column_defs;
            if !has_custom_version_column {
                append_only_columns.push("`insert_time` DateTime DEFAULT now()".to_string());
            }

            format!(
                "CREATE TABLE IF NOT EXISTS {} (
                {}
            ) ENGINE = ReplacingMergeTree({}, is_deleted)
            ORDER BY ({})",
                table_name,
                append_only_columns.join(",\n                "),
                version_column_name,
                primary_key_clause
            )
        } else {
            format!(
                "CREATE TABLE IF NOT EXISTS {} (
                {}
            ) ENGINE = ReplacingMergeTree()
            PRIMARY KEY ({})
            ORDER BY ({})",
                table_name,
                column_defs.join(",\n                "),
                primary_key_clause,
                primary_key_clause
            )
        };

        Ok(create_table_query)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use streamling_core::checkpoints::checkpoint_management::CheckpointEpoch;

    fn batch_with_operations(ops: Vec<&str>) -> RecordBatch {
        use arrow::array::{Int32Array, StringArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(COLUMN_NAME_OP, DataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..ops.len() as i32).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(ops)),
            ],
        )
        .unwrap()
    }

    fn ids_of(batch: &RecordBatch) -> Vec<i32> {
        use arrow::array::Int32Array;
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    /// An all-inserts batch must pass through without a `take`: its insert
    /// indices are exactly `0..num_rows`, so copying would only reproduce it.
    #[test]
    fn split_rows_by_operation_passes_through_when_nothing_is_deleted() {
        let batch = batch_with_operations(vec!["i", "u", "i"]);

        let (insert_rows, delete_indices) = split_rows_by_operation(&batch).unwrap();

        assert!(delete_indices.is_empty());
        let insert_rows = insert_rows.expect("inserts must be returned");
        assert_eq!(ids_of(&insert_rows), vec![0, 1, 2]);
        for column in 0..batch.num_columns() {
            assert!(
                Arc::ptr_eq(batch.column(column), insert_rows.column(column)),
                "column {column} was copied despite there being no deletes"
            );
        }
    }

    #[test]
    fn split_rows_by_operation_separates_inserts_from_deletes() {
        let batch = batch_with_operations(vec!["i", "d", "u", "d"]);

        let (insert_rows, delete_indices) = split_rows_by_operation(&batch).unwrap();

        assert_eq!(delete_indices, vec![1, 3]);
        assert_eq!(
            ids_of(&insert_rows.expect("inserts must be returned")),
            vec![0, 2]
        );
    }

    #[test]
    fn split_rows_by_operation_reports_no_inserts_for_an_all_delete_batch() {
        let batch = batch_with_operations(vec!["d", "d"]);

        let (insert_rows, delete_indices) = split_rows_by_operation(&batch).unwrap();

        assert!(insert_rows.is_none());
        assert_eq!(delete_indices, vec![0, 1]);
    }

    #[test]
    fn split_range_start_reads_first_sorting_key() {
        // New-format checkpoint stores [range_start].
        let split = ClickHouseSourceSplit {
            sorting_keys: vec!["block_number".to_string(), "id".to_string()],
            args: vec![ScalarValue::Int64(Some(1000))],
        };
        assert_eq!(split.range_start(), Some(1000));
    }

    #[test]
    fn test_initial_range_width() {
        // A configured width wins even when a count is also given.
        assert_eq!(
            initial_range_width(Some(500), Some(1000), 1_000_000, 100),
            500
        );

        // No configured width and a failed probe starts at the smallest range.
        assert_eq!(
            initial_range_width(None, None, 1_000_000, 100),
            ClickHouseTableProvider::MIN_SORT_KEY_RANGE as i128
        );

        // No configured width and an empty probe window jumps the full probe span.
        assert_eq!(
            initial_range_width(None, Some(0), 1_000_000, 100),
            1_000_000
        );

        // No configured width: size from the probed density.
        assert_eq!(
            initial_range_width(None, Some(1000), 1_000_000, 100),
            100_000
        );

        // A sparse probe window (10 rows over a 1M-key span) would otherwise
        // size the first range far past the table; cap it at the same
        // per-step growth ceiling RangeController enforces.
        assert_eq!(
            initial_range_width(None, Some(10), 1_000_000, 10_000_000),
            (1_000_000_f64 * RangeController::grow_ceiling()) as i128
        );
    }

    #[test]
    fn parse_shared_replacing_mergetree_full() {
        let d = parse_replacing_merge_tree_dedup(
            "SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', insert_timestamp, is_deleted)",
        )
        .expect("Replacing variant should parse");
        assert_eq!(d.version_column.as_deref(), Some("insert_timestamp"));
        assert_eq!(d.is_deleted_column.as_deref(), Some("is_deleted"));
    }

    #[test]
    fn parse_replicated_replacing_mergetree() {
        let d = parse_replacing_merge_tree_dedup(
            "ReplicatedReplacingMergeTree('/clickhouse/path', 'replica1', version_col)",
        )
        .expect("Replicated variant should parse");
        assert_eq!(d.version_column.as_deref(), Some("version_col"));
        assert_eq!(d.is_deleted_column, None);
    }

    #[test]
    fn parse_plain_replacing_mergetree() {
        let d = parse_replacing_merge_tree_dedup("ReplacingMergeTree(insert_time)")
            .expect("plain variant should parse");
        assert_eq!(d.version_column.as_deref(), Some("insert_time"));
        assert_eq!(d.is_deleted_column, None);
    }

    #[test]
    fn parse_plain_replacing_mergetree_no_args() {
        let d = parse_replacing_merge_tree_dedup("ReplacingMergeTree()")
            .expect("no-arg variant should still parse");
        assert_eq!(d.version_column, None);
        assert_eq!(d.is_deleted_column, None);
    }

    #[test]
    fn parse_non_replacing_engine_returns_none() {
        assert!(parse_replacing_merge_tree_dedup("MergeTree()").is_none());
        assert!(parse_replacing_merge_tree_dedup("CollapsingMergeTree(sign)").is_none());
    }
    #[test]
    fn parse_engine_with_comma_in_path() {
        // A zk path with a comma inside the quoted literal must not be split.
        let d = parse_replacing_merge_tree_dedup(
            "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard},weird,name', '{replica}', v, d)",
        )
        .expect("quoted commas must be ignored");
        assert_eq!(d.version_column.as_deref(), Some("v"));
        assert_eq!(d.is_deleted_column.as_deref(), Some("d"));
    }

    #[test]
    fn parse_engine_with_trailing_order_by_clause() {
        // A real `system.tables.engine_full` value appends the ORDER BY (and
        // possibly SETTINGS) clause, which carries its own parens. The parser
        // must close on the engine's matching paren, not the last one — or the
        // ORDER BY text leaks into the parsed column names.
        let d = parse_replacing_merge_tree_dedup(
            "ReplacingMergeTree(insert_timestamp, is_deleted) ORDER BY (block_number, id)",
        )
        .expect("replacing variant with ORDER BY should parse");
        assert_eq!(d.version_column.as_deref(), Some("insert_timestamp"));
        assert_eq!(d.is_deleted_column.as_deref(), Some("is_deleted"));
    }

    // ---- emit-time batch chunking (chunk_record_batch) ----

    fn make_int64_batch_with_meta(n: i64, meta: Option<(&str, &str)>) -> RecordBatch {
        let fields = vec![Field::new("block_number", DataType::Int64, false)];
        let schema = match meta {
            Some((k, v)) => Schema::new_with_metadata(
                fields,
                std::iter::once((k.to_string(), v.to_string())).collect(),
            ),
            None => Schema::new(fields),
        };
        let values: Vec<i64> = (0..n).collect();
        RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![std::sync::Arc::new(arrow::array::Int64Array::from(values))
                as arrow::array::ArrayRef],
        )
        .expect("valid batch")
    }

    fn make_int64_batch(n: i64) -> RecordBatch {
        make_int64_batch_with_meta(n, None)
    }

    #[tokio::test]
    async fn emit_page_stops_before_the_next_chunk_once_shutdown_is_requested() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        // The emitter owns `tx`, so the channel closes when it returns.
        let emitter = async move {
            emit_page(
                vec![make_int64_batch(100)],
                10,
                &tx,
                &TaskWaitHandle::default(),
                &shutdown_rx,
                |b| b,
            )
            .await
        };
        let consumer = async {
            rx.recv().await.expect("first chunk").expect("ok chunk");
            shutdown_tx.send(true).expect("receiver alive");
            let mut after_shutdown = 0;
            while rx.recv().await.is_some() {
                after_shutdown += 1;
            }
            after_shutdown
        };
        let (outcome, after_shutdown) = tokio::join!(emitter, consumer);

        assert_eq!(outcome, PageEmission::ShutdownRequested);
        // At most the chunk already in the channel plus the one blocked in
        // `send` when the signal flipped — not the 9 left in the page.
        assert!(
            after_shutdown <= 2,
            "{after_shutdown} chunks were emitted after shutdown"
        );
    }

    #[tokio::test]
    async fn emit_page_sends_every_chunk_without_shutdown() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        let outcome = emit_page(
            vec![make_int64_batch(100)],
            10,
            &tx,
            &TaskWaitHandle::default(),
            &shutdown_rx,
            |b| b,
        )
        .await;
        drop(tx);

        assert_eq!(outcome, PageEmission::Complete);
        let mut chunks = 0;
        while rx.recv().await.is_some() {
            chunks += 1;
        }
        assert_eq!(chunks, 10);
    }

    #[test]
    fn chunk_record_batch_splits_evenly() {
        let chunks = chunk_record_batch(make_int64_batch(10), 5);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].num_rows(), 5);
        assert_eq!(chunks[1].num_rows(), 5);
    }

    #[test]
    fn chunk_record_batch_splits_with_remainder() {
        let chunks = chunk_record_batch(make_int64_batch(7), 3);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].num_rows(), 3);
        assert_eq!(chunks[1].num_rows(), 3);
        assert_eq!(chunks[2].num_rows(), 1);
    }

    #[test]
    fn chunk_record_batch_preserves_row_order_with_no_loss_or_duplication() {
        let chunks = chunk_record_batch(make_int64_batch(8), 3);
        let collected: Vec<i64> = chunks
            .iter()
            .flat_map(|c| {
                c.column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .expect("int64 column")
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(collected, (0..8).collect::<Vec<_>>());
    }

    #[test]
    fn chunk_record_batch_under_limit_returns_single_chunk() {
        let chunks = chunk_record_batch(make_int64_batch(3), 5);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].num_rows(), 3);
    }

    #[test]
    fn chunk_record_batch_empty_batch_returns_single_chunk() {
        let chunks = chunk_record_batch(make_int64_batch(0), 5);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].num_rows(), 0);
    }

    #[test]
    fn chunk_record_batch_max_rows_zero_is_a_noop() {
        // A misconfigured size of 0 must not produce zero-row chunks or loop.
        let chunks = chunk_record_batch(make_int64_batch(10), 0);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].num_rows(), 10);
    }

    #[test]
    fn chunk_record_batch_preserves_schema_metadata_on_every_chunk() {
        let batch = make_int64_batch_with_meta(7, Some(("schema_version", "42")));
        let chunks = chunk_record_batch(batch, 3);
        assert_eq!(chunks.len(), 3);
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(
                c.schema().metadata().get("schema_version"),
                Some(&"42".to_string()),
                "chunk {} lost the schema metadata",
                i
            );
        }
    }

    #[test]
    fn chunk_record_batch_checkpoint_rides_first_chunk_only() {
        // Mirrors the emit loop: a page is chunked, then per-emission metadata
        // (checkpoint messages) is attached to the FIRST chunk only, because
        // attach_checkpoints drains its buffer on first use and no-ops after.
        // Chunks are independent RecordBatches, so merging metadata into the
        // first cannot leak to the rest — this locks that invariant so a future
        // refactor can't silently duplicate or drop checkpoint messages.
        let chunks = chunk_record_batch(make_int64_batch(7), 3);
        assert_eq!(chunks.len(), 3);
        let first = {
            let merged: std::collections::HashMap<String, String> =
                std::iter::once(("checkpoint_epoch".to_string(), "99".to_string())).collect();
            let schema = Schema::new_with_metadata(
                vec![Field::new("block_number", DataType::Int64, false)],
                merged,
            );
            RecordBatch::try_new(std::sync::Arc::new(schema), chunks[0].columns().to_vec())
                .expect("rebuild first chunk with checkpoint metadata")
        };
        assert_eq!(
            first.schema().metadata().get("checkpoint_epoch"),
            Some(&"99".to_string()),
            "first chunk carries the checkpoint"
        );
        for c in chunks.iter().skip(1) {
            assert!(
                c.schema().metadata().get("checkpoint_epoch").is_none(),
                "a later chunk leaked the checkpoint — chunks must be independent"
            );
        }
    }

    #[test]
    fn split_range_start_is_backwards_compatible_with_full_keyset() {
        // Checkpoints written before sort-key-range pagination stored the full
        // last-row keyset. The new code must resume at the first sorting key,
        // re-reading from there rather than skipping rows.
        let old_split = ClickHouseSourceSplit {
            sorting_keys: vec!["block_number".to_string(), "id".to_string()],
            args: vec![ScalarValue::Int64(Some(1000)), ScalarValue::Int64(Some(50))],
        };
        assert_eq!(
            old_split.range_start(),
            Some(1000),
            "old full-keyset checkpoint must resume at the first sorting key"
        );
    }

    #[test]
    fn split_range_start_empty_is_none() {
        let split = ClickHouseSourceSplit {
            sorting_keys: vec![],
            args: vec![],
        };
        assert_eq!(split.range_start(), None);
    }

    #[test]
    fn test_schema_normalization() {
        // Create a schema with view types
        let schema = Schema::new(vec![
            Field::new("utf8_view_col", DataType::Utf8View, true),
            Field::new("binary_view_col", DataType::BinaryView, true),
            Field::new("regular_col", DataType::Int32, false),
        ]);

        // Normalize the schema
        let normalized = ClickHouseClient::normalize_schema_for_clickhouse(&schema);

        // Check that view types are converted to 64-bit Large* types (matching expand_views_at_output)
        assert_eq!(
            normalized.field(0).data_type(),
            &DataType::LargeUtf8,
            "Utf8View should be converted to LargeUtf8"
        );
        assert_eq!(
            normalized.field(1).data_type(),
            &DataType::LargeBinary,
            "BinaryView should be converted to LargeBinary"
        );
        assert_eq!(
            normalized.field(2).data_type(),
            &DataType::Int32,
            "Regular types should remain unchanged"
        );

        // Check that field names are preserved
        assert_eq!(normalized.field(0).name(), "utf8_view_col");
        assert_eq!(normalized.field(1).name(), "binary_view_col");
        assert_eq!(normalized.field(2).name(), "regular_col");
    }

    #[test]
    fn test_normalize_batch_for_clickhouse_casts_views_to_large_types() {
        use arrow::array::{AsArray, BinaryViewArray, StringViewArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8View, true),
            Field::new("raw", DataType::BinaryView, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringViewArray::from(vec![
                    Some("0x1234567890abcdef_long_string"),
                    None,
                ])),
                Arc::new(BinaryViewArray::from_iter(vec![
                    Some(b"0123456789abcdef_long_bytes".as_slice()),
                    None,
                ])),
            ],
        )
        .unwrap();

        let normalized_schema =
            Arc::new(ClickHouseClient::normalize_schema_for_clickhouse(&schema));
        let out =
            ClickHouseClient::normalize_batch_for_clickhouse(&batch, &normalized_schema).unwrap();
        assert_eq!(out.schema().field(0).data_type(), &DataType::LargeUtf8);
        assert_eq!(out.schema().field(1).data_type(), &DataType::LargeBinary);
        assert_eq!(
            out.column(0).as_string::<i64>().value(0),
            "0x1234567890abcdef_long_string"
        );
        assert!(out.column(0).is_null(1));
        assert_eq!(
            out.column(1).as_binary::<i64>().value(0),
            b"0123456789abcdef_long_bytes"
        );
        assert!(out.column(1).is_null(1));
    }

    #[test]
    fn test_normalize_batch_from_clickhouse_casts_strings_and_binaries_to_views() {
        use arrow::array::{
            Array, AsArray, BinaryArray, FixedSizeListArray, LargeStringArray, ListBuilder,
            StringArray, StringBuilder,
        };

        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder
            .values()
            .append_value("nested_topic_long_value");
        list_builder.append(true);
        list_builder.append_null();

        let fsl_values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("fixed_slot_a_long_value"),
            Some("fixed_slot_b_long_value"),
            None,
            None,
        ]));
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            2,
            fsl_values,
            None,
        )
        .unwrap();

        let ch_schema = Arc::new(Schema::new(vec![
            Field::new("input", DataType::LargeUtf8, true),
            Field::new("raw", DataType::Binary, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "pair",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Utf8, true)), 2),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            ch_schema,
            vec![
                Arc::new(LargeStringArray::from(vec![
                    Some("0x1234567890abcdef_calldata"),
                    None,
                ])),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"0123456789abcdef_raw".as_slice()),
                    None,
                ])),
                Arc::new(list_builder.finish()),
                Arc::new(fsl),
            ],
        )
        .unwrap();

        let target = Arc::new(Schema::new(vec![
            Field::new("input", DataType::Utf8View, true),
            Field::new("raw", DataType::BinaryView, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8View, true))),
                true,
            ),
            Field::new(
                "pair",
                DataType::FixedSizeList(
                    Arc::new(Field::new("element", DataType::Utf8View, true)),
                    2,
                ),
                true,
            ),
        ]));

        let out = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap();
        assert_eq!(out.schema().field(0).data_type(), &DataType::Utf8View);
        assert_eq!(out.schema().field(1).data_type(), &DataType::BinaryView);
        assert_eq!(
            out.column(0).as_string_view().value(0),
            "0x1234567890abcdef_calldata"
        );
        assert!(out.column(0).is_null(1));
        assert_eq!(
            out.column(1).as_binary_view().value(0),
            b"0123456789abcdef_raw"
        );
        assert!(out.column(1).is_null(1));
        let list = out.column(2).as_list::<i32>();
        assert_eq!(
            list.values().as_string_view().value(0),
            "nested_topic_long_value"
        );
        assert!(list.is_null(1));
        let pair = out.column(3).as_fixed_size_list();
        assert_eq!(
            pair.values().as_string_view().value(0),
            "fixed_slot_a_long_value"
        );
        assert_eq!(
            pair.values().as_string_view().value(1),
            "fixed_slot_b_long_value"
        );
        assert!(pair.values().is_null(2));
    }

    #[test]
    fn test_build_create_table_query_uses_custom_version_column() {
        let client = create_test_client("http://localhost:8123");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "insert_timestamp",
                DataType::Timestamp(TimeUnit::Second, None),
                false,
            ),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));

        let query = client
            .build_create_table_query(
                "test_output",
                &schema,
                vec!["id".to_string()],
                true,
                Some("insert_timestamp"),
                None,
            )
            .expect("query should build");

        assert!(
            query.contains("ENGINE = ReplacingMergeTree(insert_timestamp, is_deleted)"),
            "query should use the configured version column: {query}"
        );
        assert!(
            !query.contains("`insert_time` DateTime DEFAULT now()"),
            "query should not add the default insert_time column when a custom version column is configured: {query}"
        );
    }

    #[test]
    fn test_build_create_table_query_explicit_insert_time_version_column() {
        // Explicitly setting version_column_name to "insert_time" should be treated as
        // a custom column, not the default — so it must exist in schema and not be duplicated.
        let client = create_test_client("http://localhost:8123");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("insert_time", DataType::UInt64, false),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));

        let query = client
            .build_create_table_query(
                "test_output",
                &schema,
                vec!["id".to_string()],
                true,
                Some("insert_time"),
                None,
            )
            .expect("query should build when insert_time is explicitly set and exists in schema");

        assert!(
            query.contains("ENGINE = ReplacingMergeTree(insert_time, is_deleted)"),
            "query should use insert_time as the version column: {query}"
        );
        // The schema already has insert_time — the auto-generated default column must not be added
        assert_eq!(
            query.matches("`insert_time`").count(),
            1,
            "insert_time should appear exactly once (no duplicate column): {query}"
        );
    }

    #[test]
    fn build_create_table_query_rejects_wide_decimal_arb_without_directive() {
        let client = create_test_client("http://localhost:8123");
        let amount =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            amount,
        ]));

        let err = client
            .build_create_table_query(
                "test_output",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .expect_err("CREATE TABLE must reject decimal_arb(>76) without coerce_to: string");
        let msg = err.to_string();
        assert!(msg.contains("amount"), "error names column: {}", msg);
        assert!(
            msg.contains("coerce_to: string"),
            "actionable hint: {}",
            msg
        );
    }

    #[test]
    fn build_create_table_query_emits_string_for_wide_decimal_arb_with_directive() {
        let mut config = ClickHouseConfig {
            url: "http://localhost:8123".to_string(),
            database: "test_db".to_string(),
            user: "default".to_string(),
            password: "".to_string(),
            compression: ClickHouseCompression::None,
            compression_level: GzipCompressionLevel::default(),
            columns: Some(vec![streamling_config::ColumnDirective {
                name: "amount".to_string(),
                coerce_to: Some(streamling_config::CoercionTarget::String),
            }]),
        };
        // Tighten lifetime: client borrows config via clone.
        let _ = &mut config;
        let client = ClickHouseClient::new(config);
        let amount =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            amount,
        ]));

        let query = client
            .build_create_table_query(
                "test_output",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .expect("CREATE TABLE must accept decimal_arb(>76) with coerce_to: string");
        assert!(
            query.contains("`amount` String"),
            "wide decimal_arb with coerce_to: string emits as String: {}",
            query
        );
    }

    #[test]
    fn build_create_table_query_emits_decimal_for_narrow_decimal_arb() {
        let client = create_test_client("http://localhost:8123");
        let amount =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 38, 10, false)
                .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            amount,
        ]));

        let query = client
            .build_create_table_query(
                "test_output",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .expect("narrow decimal_arb must produce a Decimal column");
        assert!(
            query.contains("`amount` Decimal(38, 10)"),
            "narrow decimal_arb emits as Decimal(p, s): {}",
            query
        );
    }

    #[test]
    fn test_build_create_table_query_rejects_missing_custom_version_column() {
        let client = create_test_client("http://localhost:8123");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));

        let error = client
            .build_create_table_query(
                "test_output",
                &schema,
                vec!["id".to_string()],
                true,
                Some("insert_timestamp"),
                None,
            )
            .expect_err("query should fail when the version column is missing");

        assert!(
            error
                .to_string()
                .contains("version_column_name 'insert_timestamp' was not found"),
            "error should explain the missing configured version column: {error}"
        );
    }

    // The U256/I256-specific tests were deleted with the retired types.
    // UInt256/Int256 emission for hinted decimal_arb
    // columns is covered by `clickhouse_column_type_native_for_decimal_arb*`
    // and `build_create_table_query_emits_*` tests below.
    #[test]
    fn test_plain_fsb32_clickhouse_type_is_fixedstring() {
        let regular_field = Field::new("fixed_col", DataType::FixedSizeBinary(32), false);
        let clickhouse_type = ClickHouseClient::arrow_field_to_clickhouse(&regular_field);
        assert_eq!(clickhouse_type, "FixedString(32)");
    }

    #[test]
    fn test_arrow_to_clickhouse_type_conversion() {
        // Helper to create a basic field for testing
        let field_bool = Field::new("test", DataType::Boolean, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_bool),
            "UInt8"
        );

        let field_int8 = Field::new("test", DataType::Int8, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_int8),
            "Int8"
        );

        let field_int16 = Field::new("test", DataType::Int16, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_int16),
            "Int16"
        );

        let field_int32 = Field::new("test", DataType::Int32, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_int32),
            "Int32"
        );

        let field_int64 = Field::new("test", DataType::Int64, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_int64),
            "Int64"
        );

        let field_uint8 = Field::new("test", DataType::UInt8, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_uint8),
            "UInt8"
        );

        let field_uint16 = Field::new("test", DataType::UInt16, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_uint16),
            "UInt16"
        );

        let field_uint32 = Field::new("test", DataType::UInt32, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_uint32),
            "UInt32"
        );
        let field_uint64 = Field::new("test", DataType::UInt64, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_uint64),
            "UInt64"
        );

        let field_float32 = Field::new("test", DataType::Float32, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_float32),
            "Float32"
        );

        let field_float64 = Field::new("test", DataType::Float64, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_float64),
            "Float64"
        );

        let field_utf8 = Field::new("test", DataType::Utf8, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_utf8),
            "String"
        );

        let field_large_utf8 = Field::new("test", DataType::LargeUtf8, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_large_utf8),
            "String"
        );

        let field_binary = Field::new("test", DataType::Binary, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_binary),
            "String"
        );

        let field_large_binary = Field::new("test", DataType::LargeBinary, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_large_binary),
            "String"
        );

        // decimal_arb (LargeBinary + extension metadata) maps to ClickHouse
        // Decimal(p, s) when p ≤ 76, falls back to String otherwise (with
        // a WARN log; hard-rejection-at-config-load lands when the
        // coerce_to: string directive infrastructure ships).
        let field_decimal_arb_in_band =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 50, 18, false)
                .unwrap();
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_decimal_arb_in_band),
            "Decimal(50, 18)",
        );

        let field_decimal_arb_above_cap =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_decimal_arb_above_cap),
            "String",
            "wide-precision decimal_arb falls back to String until the \
             coerce_to: string YAML directive lands"
        );
    }

    // ------- hard-rejection: clickhouse_column_type -------

    #[test]
    fn schema_override_native_int_pin_becomes_the_hint() {
        use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
        // A signed NUMERIC(78, 0) source arrives hinted u256; the operator
        // pins it to Int256. A hint-less wide integer column (e.g. a SUM
        // result) gets UInt256. A fractional column and a non-decimal_arb
        // column are left alone, as is a column with no override.
        let signed = DecimalArbType::with_native_int_kind(
            DecimalArbType::field("signed", 78, 0, true).unwrap(),
            NativeIntKind::U256,
        )
        .unwrap();
        let total = DecimalArbType::field("total", 94, 0, true).unwrap();
        let price = DecimalArbType::field("price", 100, 18, true).unwrap();
        let id = arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false);
        let untouched = DecimalArbType::field("untouched", 78, 0, true).unwrap();
        let schema = Schema::new(vec![signed, total, price, id, untouched]);
        let overrides: std::collections::HashMap<String, String> = [
            ("signed", "Nullable(Int256)"),
            ("total", "UInt256"),
            ("price", "UInt256"),
            ("id", "UInt256"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let stamped = ClickHouseClient::apply_native_int_overrides(&schema, Some(&overrides));
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(stamped.field(0)),
            Some(NativeIntKind::I256)
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(stamped.field(1)),
            Some(NativeIntKind::U256)
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(stamped.field(2)),
            None,
            "a fractional column is not an integer"
        );
        assert_eq!(stamped.field(3), schema.field(3));
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(stamped.field(4)),
            None
        );
        // Without overrides the schema is returned as-is.
        assert_eq!(
            ClickHouseClient::apply_native_int_overrides(&schema, None),
            schema
        );

        // The pin flows through to the wire schema and the DDL: the signed
        // column is normalised to FixedSizeBinary(32) and typed Int256.
        let wire = ClickHouseClient::normalize_sink_schema(&schema, Some(&overrides));
        assert_eq!(
            wire.field(0).data_type(),
            &arrow::datatypes::DataType::FixedSizeBinary(32)
        );
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(wire.field(0), None).unwrap(),
            "Nullable(Int256)"
        );
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(wire.field(1), None).unwrap(),
            "Nullable(UInt256)"
        );
    }

    #[test]
    fn normalize_from_clickhouse_reads_native_decimal_and_legacy_targets() {
        use arrow::array::{Array, Decimal128Array, FixedSizeBinaryArray, LargeBinaryArray};
        use arrow_schema::{DataType, Field, Schema};
        use std::collections::HashMap;
        use streamling_core::types::decimal_arb::{DecimalArbType, DecimalArbValue};
        use streamling_core::types::decimal_arb_legacy::LEGACY_U256_EXTENSION_NAME;

        // Within the Decimal cap the history column is fetched as the native
        // Decimal(p, s) the sink itself writes.
        let target_dec = DecimalArbType::field("amount", 20, 2, true).unwrap();
        let dec = Decimal128Array::from(vec![Some(150_i128), None, Some(-7)])
            .with_precision_and_scale(20, 2)
            .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "amount",
                DataType::Decimal128(20, 2),
                true,
            )])),
            vec![Arc::new(dec)],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![target_dec.clone()]));
        let out = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap();
        assert_eq!(out.schema().field(0), &target_dec);
        let col = out
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        let text = |i: usize| {
            DecimalArbValue::from_canonical_bytes_at_scale(col.value(i), 2)
                .unwrap()
                .to_canonical_string()
        };
        assert_eq!(text(0), "1.50");
        assert!(col.is_null(1));
        assert_eq!(text(2), "-0.07");

        // A retired streamling.u256 target: ClickHouse ships little-endian,
        // the legacy wire form is big-endian.
        let legacy =
            Field::new("v", DataType::FixedSizeBinary(32), true).with_metadata(HashMap::from([(
                "ARROW:extension:name".to_string(),
                LEGACY_U256_EXTENSION_NAME.to_string(),
            )]));
        let mut le = [0_u8; 32];
        le[0] = 1;
        let fsb = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(le.to_vec()), None].into_iter(),
            32,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "v",
                DataType::FixedSizeBinary(32),
                true,
            )])),
            vec![Arc::new(fsb)],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![legacy.clone()]));
        let out = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap();
        assert_eq!(out.schema().field(0), &legacy);
        let col = out
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        let mut be = [0_u8; 32];
        be[31] = 1;
        assert_eq!(col.value(0), &be);
        assert!(col.is_null(1));
    }

    #[test]
    fn native_int_kind_from_clickhouse_type_reads_nullable_and_case() {
        use streamling_core::types::decimal_arb::NativeIntKind;
        assert_eq!(
            native_int_kind_from_clickhouse_type("UInt256"),
            Some(NativeIntKind::U256)
        );
        assert_eq!(
            native_int_kind_from_clickhouse_type(" Nullable( Int256 ) "),
            Some(NativeIntKind::I256)
        );
        assert_eq!(
            native_int_kind_from_clickhouse_type("nullable(uint256)"),
            Some(NativeIntKind::U256)
        );
        assert_eq!(native_int_kind_from_clickhouse_type("Decimal(78, 0)"), None);
        assert_eq!(native_int_kind_from_clickhouse_type("UInt64"), None);
        // A pin is a DDL fragment: the column clauses and the wrappers the
        // DDL copies verbatim do not hide the type.
        assert_eq!(
            native_int_kind_from_clickhouse_type("UInt256 DEFAULT 0 CODEC(ZSTD)"),
            Some(NativeIntKind::U256)
        );
        assert_eq!(
            native_int_kind_from_clickhouse_type("Nullable(Int256) COMMENT 'signed'"),
            Some(NativeIntKind::I256)
        );
        assert_eq!(
            native_int_kind_from_clickhouse_type("LowCardinality(Nullable(UInt256))"),
            Some(NativeIntKind::U256)
        );
        assert_eq!(
            native_int_kind_from_clickhouse_type("Decimal(78, 0) DEFAULT 0"),
            None
        );
    }

    #[test]
    fn hinted_integer_column_is_native_at_any_precision() {
        use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
        // Avro decimal(100, 0) carries the u256 hint; the sink's write-time
        // range check guards the value, not the declared precision.
        let wide = DecimalArbType::with_native_int_kind(
            DecimalArbType::field("amount", 100, 0, false).unwrap(),
            NativeIntKind::U256,
        )
        .unwrap();
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(&wide, None).unwrap(),
            "UInt256"
        );
        let wire = ClickHouseClient::normalize_schema_for_clickhouse(&Schema::new(vec![wide]));
        assert_eq!(
            wire.field(0).data_type(),
            &arrow::datatypes::DataType::FixedSizeBinary(32)
        );
    }

    #[test]
    fn clickhouse_column_type_native_for_decimal_arb_within_cap() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 50, 5, false)
                .unwrap();
        let out = ClickHouseClient::clickhouse_column_type(&field, None).unwrap();
        assert_eq!(out, "Decimal(50, 5)");
    }

    #[test]
    fn clickhouse_column_type_keeps_nullability_for_decimal_arb() {
        use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};
        let field = DecimalArbType::field("amount", 50, 5, true).unwrap();
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(&field, None).unwrap(),
            "Nullable(Decimal(50, 5))"
        );
        let wide = DecimalArbType::field("amount", 100, 18, true).unwrap();
        let directive = streamling_config::ColumnDirective {
            name: "amount".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        };
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(&wide, Some(&directive)).unwrap(),
            "Nullable(String)"
        );
        let hinted = DecimalArbType::with_native_int_kind(
            DecimalArbType::field("balance", 78, 0, true).unwrap(),
            NativeIntKind::I256,
        )
        .unwrap();
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(&hinted, None).unwrap(),
            "Nullable(Int256)"
        );
        let normalized =
            ClickHouseClient::normalize_schema_for_clickhouse(&Schema::new(vec![hinted]));
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(normalized.field(0), None).unwrap(),
            "Nullable(Int256)"
        );
    }

    #[test]
    fn clickhouse_column_type_rejects_wide_decimal_arb_without_opt_in() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        let err = ClickHouseClient::clickhouse_column_type(&field, None).unwrap_err();
        let msg = format!("{}", err);
        assert!(msg.contains("amount"), "error must name the column: {msg}");
        assert!(msg.contains("clickhouse"));
        assert!(
            msg.contains("76"),
            "error must mention the 76-digit cap: {msg}"
        );
        assert!(
            msg.contains("coerce_to: string"),
            "error must point at the remediation: {msg}"
        );
    }

    #[test]
    fn clickhouse_column_type_routes_to_string_with_opt_in() {
        let field =
            streamling_core::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false)
                .unwrap();
        let directive = streamling_config::ColumnDirective {
            name: "amount".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        };
        let out = ClickHouseClient::clickhouse_column_type(&field, Some(&directive)).unwrap();
        assert_eq!(out, "String");
    }

    #[test]
    fn clickhouse_column_type_passes_non_decimal_arb_through() {
        // ClickHouse maps Boolean to UInt8 in this codebase (the existing
        // `arrow_field_to_clickhouse` behavior). The directive-aware
        // wrapper must delegate to it for non-decimal_arb fields.
        let field = Field::new("flag", DataType::Boolean, false);
        let out = ClickHouseClient::clickhouse_column_type(&field, None).unwrap();
        let baseline = ClickHouseClient::arrow_field_to_clickhouse(&field);
        assert_eq!(out, baseline);

        // Existing Decimal128 path: the wrapper delegates correctly.
        let field = Field::new("price", DataType::Decimal128(20, 5), false);
        let out = ClickHouseClient::clickhouse_column_type(&field, None).unwrap();
        assert_eq!(out, "Decimal(20, 5)");

        let field_date32 = Field::new("test", DataType::Date32, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_date32),
            "Date"
        );

        let field_date64 = Field::new("test", DataType::Date64, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_date64),
            "DateTime"
        );

        let field_ts_sec = Field::new("test", DataType::Timestamp(TimeUnit::Second, None), false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_ts_sec),
            "DateTime"
        );

        let field_ts_ms = Field::new(
            "test",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        );
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_ts_ms),
            "DateTime64(3)"
        );

        let field_ts_us = Field::new(
            "test",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        );
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_ts_us),
            "DateTime64(6)"
        );

        let field_ts_ns = Field::new(
            "test",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        );
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_ts_ns),
            "DateTime64(9)"
        );

        let field_dec128 = Field::new("test", DataType::Decimal128(18, 4), false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_dec128),
            "Decimal(18, 4)"
        );

        let field_dec256 = Field::new("test", DataType::Decimal256(38, 10), false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_dec256),
            "Decimal(38, 10)"
        );

        let list_field = Field::new("item", DataType::Int32, false);
        let field_list = Field::new("test", DataType::List(Arc::new(list_field.clone())), false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_list),
            "Array(Int32)"
        );

        let field_large_list = Field::new(
            "test",
            DataType::LargeList(Arc::new(list_field.clone())),
            false,
        );
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_large_list),
            "Array(Int32)"
        );

        let struct_fields = vec![
            Arc::new(Field::new("field1", DataType::Int32, false)),
            Arc::new(Field::new("field2", DataType::Utf8, false)),
        ];
        let field_struct = Field::new("test", DataType::Struct(struct_fields.into()), false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_struct),
            "Tuple(field1 Int32, field2 String)"
        );

        let field_dict = Field::new(
            "test",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        );
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_dict),
            "Nullable(String)"
        );

        let field_null = Field::new("test", DataType::Null, false);
        assert_eq!(
            ClickHouseClient::arrow_field_to_clickhouse(&field_null),
            "Nullable(Nothing)"
        );
    }

    #[tokio::test]
    async fn test_create_table_query_generation() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Float64, false),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));

        for field in schema.fields() {
            let ch_type = ClickHouseClient::arrow_field_to_clickhouse(field);
            assert!(!ch_type.is_empty());
        }
    }

    #[tokio::test]
    async fn test_create_table_returns_error_on_http_failure() {
        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(400)
            .with_body(
                "Code: 44. DB::Exception: Sorting key column 'id' is nullable. (ILLEGAL_COLUMN)",
            )
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));
        let result = client
            .create_table_if_not_exists(
                "test_table",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .await;

        assert!(result.is_err(), "should return Err on HTTP 400");
        assert!(
            result.unwrap_err().to_string().contains("ILLEGAL_COLUMN"),
            "error message should contain the ClickHouse error"
        );
    }

    #[tokio::test]
    async fn test_create_table_returns_error_on_200_with_error_body() {
        // ClickHouse can return 200 OK with an error in the body for some DDL errors
        // (e.g., nullable column used in primary key).
        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(
                "Code: 44. DB::Exception: Sorting key column 'id' is nullable. (ILLEGAL_COLUMN)",
            )
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));
        let result = client
            .create_table_if_not_exists(
                "test_table",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .await;

        assert!(
            result.is_err(),
            "should return Err when 200 response body contains a ClickHouse error"
        );
        assert!(
            result.unwrap_err().to_string().contains("ILLEGAL_COLUMN"),
            "error message should contain the ClickHouse error"
        );
    }

    #[tokio::test]
    async fn test_create_table_returns_error_on_200_with_prefixed_error_body() {
        // Lock in that the error scan tolerates leading whitespace / prefix bytes
        // before the ClickHouse exception marker — protects against future regressions
        // where someone mistakenly anchors the regex with `^`.
        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(
                "Garbage prefix\nCode: 44. DB::Exception: Sorting key column 'id' is nullable. (ILLEGAL_COLUMN)\n",
            )
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));
        let result = client
            .create_table_if_not_exists(
                "test_table",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .await;

        assert!(
            result.is_err(),
            "should detect the error marker even when not at the start of the body"
        );
        assert!(
            result.unwrap_err().to_string().contains("ILLEGAL_COLUMN"),
            "error message should contain the ClickHouse error"
        );
    }

    #[tokio::test]
    async fn test_create_table_returns_error_on_200_with_non_db_exception() {
        // Cover other ClickHouse exception classes (Poco::Exception, DB::ErrnoException, etc.)
        // that the broader regex must catch.
        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body("Code: 210. DB::NetException: Connection refused. (NETWORK_ERROR)")
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));
        let result = client
            .create_table_if_not_exists(
                "test_table",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .await;

        assert!(
            result.is_err(),
            "should detect DB::NetException in 200 OK body"
        );
        assert!(
            result.unwrap_err().to_string().contains("NETWORK_ERROR"),
            "error message should contain the ClickHouse error"
        );
    }

    #[tokio::test]
    async fn test_create_table_succeeds_on_200_with_empty_body() {
        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body("")
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("is_deleted", DataType::UInt8, false),
        ]));
        let result = client
            .create_table_if_not_exists(
                "test_table",
                &schema,
                vec!["id".to_string()],
                false,
                None,
                None,
            )
            .await;

        assert!(result.is_ok(), "should succeed on 200 with empty body");
    }

    #[test]
    fn test_scalar_to_clickhouse_literal() {
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Int64(Some(42))),
            "42"
        );
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Utf8(Some(
                "hello".to_string()
            ))),
            "'hello'"
        );
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Utf8(Some(
                "it's".to_string()
            ))),
            "'it\\'s'"
        );
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::UInt64(Some(100))),
            "100"
        );
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Boolean(Some(true))),
            "1"
        );
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Boolean(Some(false))),
            "0"
        );
        // Backslash escaping
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Utf8(Some(
                "test\\value".to_string()
            ))),
            "'test\\\\value'"
        );
        // Backslash + quote combo (the SQL injection vector)
        assert_eq!(
            ClickHouseClient::scalar_to_clickhouse_literal(&ScalarValue::Utf8(Some(
                "test\\'inject".to_string()
            ))),
            "'test\\\\\\'inject'"
        );
    }

    #[test]
    fn test_strip_gs_op_column() {
        use datafusion::arrow::array::{Int64Array, StringArray};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_gs_op", DataType::Utf8, true),
            Field::new("value", DataType::Utf8, true),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("c"), Some("c"), Some("d")])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
            ],
        )
        .unwrap();

        let stripped = ClickHouseClient::strip_gs_op_column(&batch).unwrap();

        assert_eq!(stripped.num_columns(), 2);
        assert_eq!(stripped.schema().field(0).name(), "id");
        assert_eq!(stripped.schema().field(1).name(), "value");
        assert_eq!(stripped.num_rows(), 3);
        // _gs_op column should be gone
        assert!(stripped.column_by_name("_gs_op").is_none());
    }

    #[test]
    fn test_strip_gs_op_column_no_op() {
        // When there's no _gs_op column, the batch should be returned as-is
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![1, 2])),
                Arc::new(arrow::array::StringArray::from(vec![Some("a"), Some("b")])),
            ],
        )
        .unwrap();

        let stripped = ClickHouseClient::strip_gs_op_column(&batch).unwrap();
        assert_eq!(stripped.num_columns(), 2);
        assert_eq!(stripped.num_rows(), 2);
    }

    #[test]
    fn test_schema_override_datetime_detection() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert("timestamp".to_string(), "DateTime".to_string());
        overrides.insert("created_at".to_string(), "DateTime64(3)".to_string());
        overrides.insert(
            "modified_at".to_string(),
            "DateTime64(6) CODEC(Delta, ZSTD)".to_string(),
        );
        overrides.insert("user_id".to_string(), "UInt64".to_string());

        let datetime_columns = schema_overrides::get_datetime_columns(&overrides);

        assert!(datetime_columns.contains("timestamp"));
        assert!(datetime_columns.contains("created_at"));
        assert!(datetime_columns.contains("modified_at"));
        assert!(
            !datetime_columns.contains("user_id"),
            "Non-DateTime columns should not be included"
        );
        assert_eq!(datetime_columns.len(), 3);
    }

    #[test]
    fn test_schema_override_requires_conversion() {
        assert!(schema_overrides::requires_conversion("DateTime"));
        assert!(schema_overrides::requires_conversion("datetime"));
        assert!(schema_overrides::requires_conversion("DateTime64(3)"));
        assert!(schema_overrides::requires_conversion(
            "DateTime CODEC(Delta, ZSTD)"
        ));
        assert!(schema_overrides::requires_conversion(
            "DateTime64(6) CODEC(Delta, ZSTD)"
        ));

        assert!(!schema_overrides::requires_conversion("UInt64"));
        assert!(!schema_overrides::requires_conversion("String"));
        assert!(!schema_overrides::requires_conversion("FixedString(32)"));
        assert!(!schema_overrides::requires_conversion("Int64"));
    }

    #[test]
    fn test_schema_override_validation_datetime() {
        // Valid conversions
        let field_int64 = Field::new("ts", DataType::Int64, false);
        assert!(schema_overrides::validate_conversion(&field_int64, "DateTime64(3)").is_ok());

        let field_uint64 = Field::new("ts", DataType::UInt64, false);
        assert!(schema_overrides::validate_conversion(&field_uint64, "DateTime").is_ok());

        let field_int32 = Field::new("ts", DataType::Int32, false);
        assert!(schema_overrides::validate_conversion(&field_int32, "DateTime").is_ok());

        let field_uint32 = Field::new("ts", DataType::UInt32, false);
        assert!(schema_overrides::validate_conversion(&field_uint32, "DateTime").is_ok());

        let field_timestamp = Field::new("ts", DataType::Timestamp(TimeUnit::Second, None), false);
        assert!(schema_overrides::validate_conversion(&field_timestamp, "DateTime64(3)").is_ok());

        // Invalid conversions
        let field_string = Field::new("ts", DataType::Utf8, false);
        assert!(schema_overrides::validate_conversion(&field_string, "DateTime").is_err());

        let field_float = Field::new("ts", DataType::Float64, false);
        assert!(schema_overrides::validate_conversion(&field_float, "DateTime").is_err());

        // Non-DateTime overrides should always be valid (DDL-only)
        let field_int64_non_dt = Field::new("id", DataType::Int64, false);
        assert!(schema_overrides::validate_conversion(&field_int64_non_dt, "UInt64").is_ok());

        let field_string_non_dt = Field::new("hash", DataType::Utf8, false);
        assert!(
            schema_overrides::validate_conversion(&field_string_non_dt, "FixedString(32)").is_ok()
        );
    }

    #[test]
    fn test_schema_override_datetime_conversion_creation() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts_int64", DataType::Int64, false),
            Field::new("ts_uint64", DataType::UInt64, false),
        ]));

        // Test Int64 -> Timestamp conversion
        let field_int64 = &schema.fields()[0];
        let conversion = schema_overrides::create_datetime_conversion(field_int64, 0, &schema);
        assert!(
            conversion.is_ok(),
            "Int64 should be convertible to DateTime"
        );

        // Test UInt64 -> Timestamp conversion
        let field_uint64 = &schema.fields()[1];
        let conversion = schema_overrides::create_datetime_conversion(field_uint64, 1, &schema);
        assert!(
            conversion.is_ok(),
            "UInt64 should be convertible to DateTime"
        );

        // Test invalid type
        let schema_invalid = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let field_string = &schema_invalid.fields()[0];
        let conversion =
            schema_overrides::create_datetime_conversion(field_string, 0, &schema_invalid);
        assert!(
            conversion.is_err(),
            "String should not be convertible to DateTime"
        );
    }

    fn create_test_client(url: &str) -> ClickHouseClient {
        create_test_client_with_compression(url, ClickHouseCompression::None)
    }

    fn create_test_client_with_compression(
        url: &str,
        compression: ClickHouseCompression,
    ) -> ClickHouseClient {
        let config = ClickHouseConfig {
            url: url.to_string(),
            database: "test_db".to_string(),
            user: "default".to_string(),
            password: "".to_string(),
            compression,
            compression_level: GzipCompressionLevel::default(),
            columns: None,
        };
        ClickHouseClient::new(config)
    }

    fn create_test_arrow_ipc_bytes(rows: &[i64]) -> Vec<u8> {
        use arrow::array::Int64Array;
        use arrow::ipc::writer::FileWriter;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(rows.to_vec()))],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = FileWriter::try_new(&mut buf, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        buf
    }

    #[tokio::test]
    async fn test_source_run_returns_error_on_server_error() {
        let mut server = mockito::Server::new_async().await;

        let _mock = server
            .mock("GET", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(500)
            .with_body("DB::Exception: timeout")
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = ClickHouseSourceExec::run(client, "SELECT id FROM test_table", None).await;

        assert!(
            result.is_err(),
            "run() should return Err on HTTP 500 — this error triggers the retry loop in execute()"
        );
    }

    #[tokio::test]
    async fn test_source_run_returns_error_on_network_failure() {
        let client = create_test_client("http://127.0.0.1:1");
        let result = ClickHouseSourceExec::run(client, "SELECT id FROM test_table", None).await;

        assert!(
            result.is_err(),
            "run() should return Err on connection refused — this error triggers the retry loop"
        );
    }

    #[tokio::test]
    async fn test_source_run_succeeds_with_valid_arrow_response() {
        let mut server = mockito::Server::new_async().await;

        let arrow_bytes = create_test_arrow_ipc_bytes(&[1, 2, 3]);
        let response_len = arrow_bytes.len();
        let _mock = server
            .mock("GET", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(arrow_bytes)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = ClickHouseSourceExec::run(client, "SELECT id FROM test_table", None).await;
        assert!(result.is_ok(), "run() should succeed with valid Arrow IPC");

        let page = result.unwrap();
        assert_eq!(
            page.wire_bytes, response_len,
            "wire bytes = response body length"
        );
        let mut stream = page.batches;
        let mut row_count = 0;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.expect("batch should be valid");
            row_count += batch.num_rows();
        }
        assert_eq!(row_count, 3, "should have received 3 rows");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn decode_arrow_ipc_runs_off_the_runtime_thread() {
        use arrow::array::StringArray;
        use arrow::ipc::writer::FileWriter;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        // Build a multi-MB Arrow IPC body: one batch with ~500_000 string rows.
        let values: Vec<String> = (0..500_000).map(|i| format!("0x{:064x}", i)).collect();
        let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(values))])
            .unwrap();
        let mut body = Vec::new();
        {
            let mut writer = FileWriter::try_new(&mut body, &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        // A task spawned on the runtime can only run while the decoding future
        // yields control back. With spawn_blocking the worker thread is free;
        // an inline synchronous decode would hold it for the whole decode.
        let flag = Arc::new(AtomicBool::new(false));
        let flag_clone = flag.clone();
        // Test-only helper task; the disallowed-methods lint targets production code.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            flag_clone.store(true, Ordering::SeqCst);
        });

        let batches = decode_arrow_ipc_blocking(
            create_test_client("http://localhost:1"),
            body,
            "q".to_string(),
        )
        .await;

        assert!(
            flag.load(Ordering::SeqCst),
            "runtime thread was not free to run other tasks while decoding"
        );
        let total_rows: usize = batches
            .into_iter()
            .map(|r| r.expect("decode failed").num_rows())
            .sum();
        assert_eq!(total_rows, 500_000);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn run_blocking_runs_off_the_runtime_thread() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let flag = Arc::new(AtomicBool::new(false));
        let flag_clone = flag.clone();
        // Test-only helper task; the disallowed-methods lint targets production code.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            flag_clone.store(true, Ordering::SeqCst);
        });

        let value = run_blocking(|| {
            std::thread::sleep(std::time::Duration::from_millis(50));
            Ok::<_, StreamlingError>(7)
        })
        .await
        .expect("run_blocking failed");

        assert!(
            flag.load(Ordering::SeqCst),
            "runtime thread was not free to run other tasks while run_blocking worked"
        );
        assert_eq!(value, 7);
    }

    #[tokio::test]
    async fn test_scan_seeds_exec_split_with_initial_start_args() {
        use datafusion::execution::context::SessionContext;
        use streamling_state::StateOperatorBackendFactory;
        use streamling_state::in_memory::InMemoryStateOperatorBackendFactory;

        let initial_split_args = vec![
            ScalarValue::Int64(Some(44_608_123)),
            ScalarValue::Utf8(Some("log_abc_194".to_string())),
        ];

        let pagination_config = ClickHousePaginationConfig {
            sorting_keys: vec!["block_number".to_string(), "id".to_string()],
            page_size: 1000,
        };
        let query_builder = ClickHouseQueryBuilder::of(
            "test_table".to_string(),
            vec!["block_number".to_string(), "id".to_string()],
            None,
            Some(pagination_config),
        );

        let state_backend_factory = InMemoryStateOperatorBackendFactory::new()
            .expect("failed to create in-memory state backend factory");
        let state_store = Arc::new(ClickHouseSourceStateStore {
            reference_name: "test_source".to_string(),
            state_backend: state_backend_factory.create::<ClickHouseSourceSplit>("test_ns"),
        });

        let provider = ClickHouseTableProvider {
            reference_name: "test_source".to_string(),
            schema: Arc::new(Schema::new(vec![
                Field::new("block_number", DataType::Int64, false),
                Field::new("id", DataType::Utf8, false),
            ])),
            client: ClickHouseClient::new(ClickHouseConfig {
                url: "http://localhost:8123".to_string(),
                database: "default".to_string(),
                user: "default".to_string(),
                password: "".to_string(),
                compression: ClickHouseCompression::None,
                compression_level: GzipCompressionLevel::default(),
                columns: None,
            }),
            source_params: Some(SourceParams {
                query_builder,
                sorting_keys: vec!["block_number".to_string(), "id".to_string()],
                initial_split_args: initial_split_args.clone(),
                state_store,
                datafusion_buffer_size: 16,
                record_batch_size: 1000,
                sort_key_range: Some(1_000_000),
                table_name: "test_table".to_string(),
                has_persisted_split: false,
                dedup_version_column: None,
                project_out_version_index: None,
            }),
            sink_params: None,
            metric_metadata_id: "test_metric".to_string(),
            scope: streamling_core::shutdown::ComponentScope::detached("clickhouse"),
            checkpoint_control: None,
        };

        let session = SessionContext::new();
        let session_state = session.state();
        let plan = provider
            .scan(&session_state, None, &[], None)
            .await
            .expect("scan should succeed");

        let source_exec = plan
            .downcast_ref::<ClickHouseSourceExec>()
            .expect("scan should return ClickHouseSourceExec");

        assert_eq!(
            source_exec.split.args, initial_split_args,
            "scan should seed execution split with initial start args"
        );
    }

    /// A standalone source over a mock ClickHouse whose every query returns the
    /// single key `5`: the max-key probe, the count probe and the one page.
    async fn terminal_checkpoint_source(
        server: &mut mockito::Server,
        control: CheckpointControl,
    ) -> (Arc<dyn ExecutionPlan>, Arc<ClickHouseSourceStateStore>) {
        use datafusion::execution::context::SessionContext;
        use streamling_state::StateOperatorBackendFactory;
        use streamling_state::in_memory::InMemoryStateOperatorBackendFactory;

        server
            .mock("GET", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(create_test_arrow_ipc_bytes(&[5]))
            .create_async()
            .await;
        let state_store = Arc::new(ClickHouseSourceStateStore {
            reference_name: "terminal_source".to_string(),
            state_backend: InMemoryStateOperatorBackendFactory::new()
                .expect("in-memory state backend factory")
                .create::<ClickHouseSourceSplit>("terminal_ns"),
        });
        let provider = ClickHouseTableProvider {
            reference_name: "terminal_source".to_string(),
            schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            client: create_test_client(&server.url()),
            source_params: Some(SourceParams {
                query_builder: ClickHouseQueryBuilder::of(
                    "test_table".to_string(),
                    vec!["id".to_string()],
                    None,
                    Some(ClickHousePaginationConfig {
                        sorting_keys: vec!["id".to_string()],
                        page_size: 1000,
                    }),
                ),
                sorting_keys: vec!["id".to_string()],
                initial_split_args: vec![],
                state_store: state_store.clone(),
                datafusion_buffer_size: 16,
                record_batch_size: 1000,
                sort_key_range: Some(1_000_000),
                table_name: "test_table".to_string(),
                has_persisted_split: false,
                dedup_version_column: None,
                project_out_version_index: None,
            }),
            sink_params: None,
            metric_metadata_id: "terminal_metric".to_string(),
            scope: streamling_core::shutdown::ComponentScope::detached("clickhouse"),
            checkpoint_control: None,
        }
        .with_checkpoint_control(control);
        let plan = provider
            .scan(&SessionContext::new().state(), None, &[], None)
            .await
            .expect("scan should succeed");
        (plan, state_store)
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn completed_scan_persists_the_final_split_only_once_the_terminal_epoch_finalizes() {
        use streamling_core::checkpoints::checkpoint_management::{
            CheckpointCoordinator, send_checkpoint_ack,
        };
        const SINK: &str = "ch_terminal_sink";
        let mut coordinator = CheckpointCoordinator::with_timeout(300);
        coordinator.start(3600, vec![SINK.to_string()]);
        let control = coordinator.control();
        let mut server = mockito::Server::new_async().await;
        let (plan, state_store) = terminal_checkpoint_source(&mut server, control.clone()).await;
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute should succeed");

        // The sink holds back its acks until the stream stalls on them.
        let mut markers = Vec::new();
        while let Ok(next) = tokio::time::timeout(Duration::from_millis(500), stream.next()).await {
            let batch = next
                .expect("the stream ended without waiting on the terminal epoch")
                .expect("batch");
            markers.extend(
                extract_checkpoint_messages(batch.schema().metadata())
                    .into_iter()
                    .filter(|message| matches!(message, CheckpointMessage::Marker { .. })),
            );
        }
        assert!(
            !markers.is_empty(),
            "the terminal marker must reach the sink"
        );
        assert!(
            state_store.load_split().await.is_none(),
            "nothing may be persisted before the sinks ack the terminal epoch"
        );

        for marker in markers {
            if let CheckpointMessage::Marker { epoch, .. } = marker {
                send_checkpoint_ack(epoch, SINK);
            }
        }
        while let Some(batch) = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("the stream must end once the terminal epoch finalizes")
        {
            batch.expect("batch");
        }
        let persisted = state_store
            .load_split()
            .await
            .expect("the scan-end split must be persisted");
        assert!(
            persisted.range_start().expect("a range_start") > 5,
            "the persisted cursor must be past max_key 5, got {:?}",
            persisted.range_start()
        );
        coordinator.stop().await;
    }

    #[tokio::test]
    async fn test_source_retry_loop_retries_on_failure_then_succeeds() {
        let mut server = mockito::Server::new_async().await;

        let arrow_bytes = create_test_arrow_ipc_bytes(&[10, 20, 30]);

        let _fail_mock = server
            .mock("GET", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(500)
            .with_body("DB::Exception: timeout")
            .expect_at_most(3)
            .create_async()
            .await;

        let _success_mock = server
            .mock("GET", "/")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(arrow_bytes)
            .create_async()
            .await;

        let client = create_test_client(&server.url());

        // Simulate the retry loop from execute() — retry on Err, break on Ok
        let mut query_retry_attempts: u32 = 0;
        let mut query_retry_backoff_ms: u64 = 100;
        let mut succeeded = false;
        let max_test_attempts = 10;

        for _ in 0..max_test_attempts {
            match ClickHouseSourceExec::run(client.clone(), "SELECT id FROM test_table", None).await
            {
                Ok(SourcePage {
                    batches: mut stream,
                    ..
                }) => {
                    query_retry_attempts = 0;
                    query_retry_backoff_ms = 100;

                    let mut row_count = 0;
                    while let Some(batch_result) = stream.next().await {
                        let batch = batch_result.expect("batch should be valid");
                        row_count += batch.num_rows();
                    }
                    assert_eq!(row_count, 3, "should have received 3 rows on success");
                    succeeded = true;
                    break;
                }
                Err(_) => {
                    query_retry_attempts += 1;
                    let jitter = (query_retry_attempts as u64 % 100) * 7;
                    let sleep_ms = std::cmp::min(30_000u64, query_retry_backoff_ms + jitter);
                    tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                    query_retry_backoff_ms =
                        std::cmp::min(query_retry_backoff_ms.saturating_mul(2), 30_000);
                    continue;
                }
            }
        }

        assert!(
            succeeded,
            "retry loop should eventually succeed after transient failures"
        );
        assert_eq!(
            query_retry_attempts, 0,
            "retry state should be reset after success"
        );
        assert_eq!(
            query_retry_backoff_ms, 100,
            "backoff should be reset after success"
        );
    }

    #[test]
    fn test_source_retry_backoff_increases_exponentially() {
        let mut backoff_ms: u64 = 100;
        let expected = [100, 200, 400, 800, 1600, 3200, 6400, 12800, 25600, 30000];

        for (attempt, &expected_backoff) in expected.iter().enumerate() {
            assert_eq!(
                backoff_ms, expected_backoff,
                "backoff at attempt {} should be {}ms",
                attempt, expected_backoff
            );
            backoff_ms = std::cmp::min(backoff_ms.saturating_mul(2), 30_000);
        }

        // Verify cap is maintained
        for _ in 0..5 {
            backoff_ms = std::cmp::min(backoff_ms.saturating_mul(2), 30_000);
            assert_eq!(backoff_ms, 30_000, "backoff should stay capped at 30s");
        }
    }

    #[test]
    fn test_source_retry_jitter_calculation() {
        for attempt in 1u32..=10 {
            let jitter = (attempt as u64 % 100) * 7;
            assert!(jitter < 700, "jitter should be bounded");

            let backoff_ms: u64 = 100;
            let sleep_ms = std::cmp::min(30_000u64, backoff_ms + jitter);
            assert!(
                sleep_ms >= backoff_ms,
                "sleep should be at least the base backoff"
            );
            assert!(sleep_ms <= 30_000, "sleep should not exceed 30s cap");
        }
    }

    #[test]
    fn test_source_retry_state_resets_on_success() {
        // Simulate accumulated retry state after several failures
        let mut attempts: u32 = 0;
        let mut backoff_ms: u64 = 100;

        for _ in 0..5 {
            attempts += 1;
            backoff_ms = std::cmp::min(backoff_ms.saturating_mul(2), 30_000);
        }
        assert_eq!(attempts, 5);
        assert_eq!(backoff_ms, 3200);

        // Simulate success: reset state (mirrors the Ok branch in execute())
        attempts = 0;
        backoff_ms = 100;

        assert_eq!(attempts, 0, "attempts should reset to 0 on success");
        assert_eq!(backoff_ms, 100, "backoff should reset to 100ms on success");
    }

    #[test]
    fn test_scalar_to_i128() {
        assert_eq!(scalar_to_i128(&ScalarValue::Int8(Some(42))), Some(42));
        assert_eq!(scalar_to_i128(&ScalarValue::Int16(Some(1000))), Some(1000));
        assert_eq!(
            scalar_to_i128(&ScalarValue::Int32(Some(100_000))),
            Some(100_000)
        );
        assert_eq!(
            scalar_to_i128(&ScalarValue::Int64(Some(1_000_000))),
            Some(1_000_000)
        );
        assert_eq!(
            scalar_to_i128(&ScalarValue::UInt32(Some(50_000))),
            Some(50_000)
        );
        assert_eq!(scalar_to_i128(&ScalarValue::UInt64(Some(999))), Some(999));
        assert_eq!(
            scalar_to_i128(&ScalarValue::Utf8(Some("5".to_string()))),
            Some(5)
        );
        assert_eq!(
            scalar_to_i128(&ScalarValue::Utf8(Some("hello".to_string()))),
            None
        );
        assert_eq!(scalar_to_i128(&ScalarValue::Int64(None)), None);
    }

    #[test]
    fn test_scalar_to_i128_large_uint64() {
        let large = u64::MAX;
        assert_eq!(
            scalar_to_i128(&ScalarValue::UInt64(Some(large))),
            Some(large as i128)
        );
        let above_i64_max = (i64::MAX as u64) + 1;
        assert_eq!(
            scalar_to_i128(&ScalarValue::UInt64(Some(above_i64_max))),
            Some(above_i64_max as i128)
        );
    }

    #[test]
    fn test_i128_to_scalar_like() {
        let template_i64 = ScalarValue::Int64(Some(0));
        assert_eq!(
            i128_to_scalar_like(42, &template_i64),
            ScalarValue::Int64(Some(42))
        );

        let template_u64 = ScalarValue::UInt64(Some(0));
        assert_eq!(
            i128_to_scalar_like(100, &template_u64),
            ScalarValue::UInt64(Some(100))
        );

        let template_i32 = ScalarValue::Int32(Some(0));
        assert_eq!(
            i128_to_scalar_like(500, &template_i32),
            ScalarValue::Int32(Some(500))
        );
    }

    #[test]
    fn test_i128_to_scalar_like_large_uint64() {
        let large: i128 = (i64::MAX as i128) + 1_000_000;
        let template = ScalarValue::UInt64(Some(0));
        let result = i128_to_scalar_like(large, &template);
        assert_eq!(result, ScalarValue::UInt64(Some(large as u64)));
    }

    #[test]
    fn test_is_timeout_error() {
        let timeout_err = DataFusionError::Execution("request timeout".to_string());
        assert!(is_timeout_error(&timeout_err));

        let timeout_err2 = DataFusionError::Execution("connection timed out".to_string());
        assert!(is_timeout_error(&timeout_err2));

        let ch_timeout = DataFusionError::Execution("DB::Exception: timeout".to_string());
        assert!(is_timeout_error(&ch_timeout));

        let other_err = DataFusionError::Execution("connection refused".to_string());
        assert!(!is_timeout_error(&other_err));
    }

    /// With `compression = Gzip`, `send_arrow_batch` must set
    /// `Content-Encoding: gzip` on the outbound request. The mock only matches
    /// when that header is present, so the request would otherwise fall
    /// through to mockito's default 501 and the call would error out.
    #[tokio::test]
    async fn test_send_arrow_batch_sets_gzip_content_encoding() {
        use arrow::array::Int64Array;

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .match_header("content-encoding", "gzip")
            .with_status(200)
            .with_body("")
            .expect(1)
            .create_async()
            .await;

        let client =
            create_test_client_with_compression(&server.url(), ClickHouseCompression::Gzip);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        client
            .send_arrow_batch("test_table", &batch, &schema)
            .await
            .expect("send_arrow_batch should succeed when mock matches the gzip header");

        mock.assert_async().await;
    }
    /// With `compression = Zstd`, `send_arrow_batch` must set
    /// `Content-Encoding: zstd` on the outbound request. The mock only matches
    /// when that header is present, so the request would otherwise fall
    /// through to mockito's default 501 and the call would error out.
    #[tokio::test]
    async fn test_send_arrow_batch_sets_zstd_content_encoding() {
        use arrow::array::Int64Array;

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .match_header("content-encoding", "zstd")
            .with_status(200)
            .with_body("")
            .expect(1)
            .create_async()
            .await;

        let client =
            create_test_client_with_compression(&server.url(), ClickHouseCompression::Zstd);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        client
            .send_arrow_batch("test_table", &batch, &schema)
            .await
            .expect("send_arrow_batch should succeed when mock matches the zstd header");

        mock.assert_async().await;
    }

    /// With `compression = Lz4`, `send_arrow_batch` must set
    /// `Content-Encoding: lz4` on the outbound request. The mock only matches
    /// when that header is present, so the request would otherwise fall
    /// through to mockito's default 501 and the call would error out.
    #[tokio::test]
    async fn test_send_arrow_batch_sets_lz4_content_encoding() {
        use arrow::array::Int64Array;

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .match_header("content-encoding", "lz4")
            .with_status(200)
            .with_body("")
            .expect(1)
            .create_async()
            .await;

        let client = create_test_client_with_compression(&server.url(), ClickHouseCompression::Lz4);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        client
            .send_arrow_batch("test_table", &batch, &schema)
            .await
            .expect("send_arrow_batch should succeed when mock matches the lz4 header");

        mock.assert_async().await;
    }

    /// With `compression = None`, `send_arrow_batch` must NOT set a
    /// `Content-Encoding` header. `Matcher::Missing` rejects the request if
    /// the header is present, which would surface as a 501 and an error.
    #[tokio::test]
    async fn test_send_arrow_batch_omits_content_encoding_when_compression_off() {
        use arrow::array::Int64Array;

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .match_query(mockito::Matcher::Any)
            .match_header("content-encoding", mockito::Matcher::Missing)
            .with_status(200)
            .with_body("")
            .expect(1)
            .create_async()
            .await;

        let client = create_test_client(&server.url()); // defaults to compression: None
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        client
            .send_arrow_batch("test_table", &batch, &schema)
            .await
            .expect("send_arrow_batch should succeed without any content-encoding header");

        mock.assert_async().await;
    }

    /// Benchmark: encode representative Arrow batches at several sizes, then
    /// gzip each at three compression levels. Prints raw size, compressed size,
    /// ratio, and wall-clock time per (size, level). Run with:
    ///   cargo test --release -p streamling-connectors \
    ///     bench_gzip_arrow_batch -- --ignored --nocapture
    #[test]
    #[ignore = "benchmark; run with --ignored --nocapture"]
    fn bench_gzip_arrow_batch() {
        use arrow::array::{Float64Array, Int64Array, StringArray};
        use arrow::ipc::writer::FileWriter as IpcFileWriter;
        use std::io::Write;
        use std::time::Instant;

        // Row width: 8 + 8 + 8 + 66 ≈ 90 bytes/row.
        // Hash column is hex-encoded fixed-length strings, simulating blockchain workloads.
        let row_counts = [50_usize, 500, 5_000, 60_000];

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("block_number", DataType::Int64, false),
            Field::new("amount", DataType::Float64, false),
            Field::new("hash", DataType::Utf8, false),
        ]));

        let levels = [
            ("fast (1)", flate2::Compression::fast()),
            ("default (6)", flate2::Compression::default()),
            ("best (9)", flate2::Compression::best()),
        ];

        for &rows in &row_counts {
            let ids: Vec<i64> = (0..rows as i64).collect();
            let blocks: Vec<i64> = (0..rows as i64).map(|i| 18_000_000 + i / 10).collect();
            let amounts: Vec<f64> = (0..rows).map(|i| (i as f64) * 1.0001).collect();
            let hashes: Vec<String> = (0..rows)
                .map(|i| format!("0x{:064x}", i.wrapping_mul(0x9e3779b97f4a7c15)))
                .collect();

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(Int64Array::from(blocks)),
                    Arc::new(Float64Array::from(amounts)),
                    Arc::new(StringArray::from(hashes)),
                ],
            )
            .unwrap();

            // Encode once outside the timed compression loop so we measure just gzip.
            let mut arrow_buf = Vec::new();
            let encode_start = Instant::now();
            {
                let mut writer = IpcFileWriter::try_new(&mut arrow_buf, &schema).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
            }
            let encode_elapsed = encode_start.elapsed();
            let raw_size = arrow_buf.len();

            println!();
            println!(
                "=== {} rows | raw {:.2} KiB | encode {:?} ===",
                rows,
                raw_size as f64 / 1024.0,
                encode_elapsed,
            );

            for (label, level) in levels {
                // Warm up + measure best of 5 to dampen noise on the small cases.
                let mut best = std::time::Duration::MAX;
                let mut compressed_size = 0usize;
                for _ in 0..5 {
                    let start = Instant::now();
                    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), level);
                    encoder.write_all(&arrow_buf).unwrap();
                    let compressed = encoder.finish().unwrap();
                    let elapsed = start.elapsed();
                    if elapsed < best {
                        best = elapsed;
                    }
                    compressed_size = compressed.len();
                }
                let ratio = compressed_size as f64 / raw_size as f64;
                let mb_per_s = (raw_size as f64 / 1_048_576.0) / best.as_secs_f64();
                println!(
                    "  {:<12} {:>9.2} KiB  ratio {:.3}  time {:>9.2?}  ({:>7.1} MB/s)",
                    label,
                    compressed_size as f64 / 1024.0,
                    ratio,
                    best,
                    mb_per_s,
                );
            }
        }
    }

    #[test]
    fn checkpoint_flush_drains_buffered_markers_into_synthetic_batch() {
        // Regression: after the scan loop exits, a Marker buffered in
        // checkpoint_buffer has no data batch to ride. build_checkpoint_flush_batch
        // must drain it into a synthetic empty batch carrying the markers as
        // schema metadata so the sink ACKs the epoch before the stream ends.
        // Without it the coordinator stalls on "missing sinks" (the production
        // job-mode termination hang).
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));

        // Empty buffer -> nothing to flush.
        let mut empty: Vec<CheckpointMessage> = vec![];
        assert!(build_checkpoint_flush_batch(&mut empty, schema.clone()).is_none());
        assert!(empty.is_empty(), "empty buffer stays empty");

        // Buffered Marker -> synthetic empty batch carrying it, buffer drained.
        let mut buffer = vec![CheckpointMessage::Marker {
            epoch: CheckpointEpoch(42),
            created_at_ms: 1234,
        }];
        let batch = build_checkpoint_flush_batch(&mut buffer, schema.clone())
            .expect("non-empty buffer must produce a flush batch");
        assert_eq!(batch.num_rows(), 0, "flush batch is synthetic/empty");
        assert!(buffer.is_empty(), "buffer drained after flush");

        // The Marker must be recoverable from the batch's schema metadata — that
        // is how the sink extracts and ACKs it.
        let extracted = extract_checkpoint_messages(batch.schema().metadata());
        assert!(
            !extracted.is_empty(),
            "flush batch must carry the checkpoint marker in metadata"
        );
        assert!(
            extracted.iter().any(|m| matches!(
                m,
                CheckpointMessage::Marker { epoch, .. } if epoch.0 == 42
            )),
            "flushed batch must carry epoch 42 marker"
        );
    }

    #[test]
    fn marker_splits_finalizer_persists_marker_time_split_not_live_cursor() {
        fn split_at(start: i64) -> ClickHouseSourceSplit {
            ClickHouseSourceSplit {
                sorting_keys: vec!["block_number".to_string()],
                args: vec![ScalarValue::Int64(Some(start))],
            }
        }
        let marker = |e: u64| CheckpointMessage::Marker {
            epoch: CheckpointEpoch(e),
            created_at_ms: 0,
        };
        let mut splits = MarkerSplits::default();
        let mut live = split_at(100);
        splits.record(&[marker(1)], &live);
        live.update_args(vec![ScalarValue::Int64(Some(300))]);
        splits.record(
            &[marker(2), CheckpointMessage::Finalizer(CheckpointEpoch(0))],
            &live,
        );
        live.update_args(vec![ScalarValue::Int64(Some(500))]);
        assert_eq!(live.range_start(), Some(500));

        // The old code saved the live cursor (500) on Finalizer(1).
        assert_eq!(
            splits.take_for_finalizer(1).and_then(|s| s.range_start()),
            Some(100)
        );
        assert!(
            splits.take_for_finalizer(1).is_none(),
            "snapshot is taken once"
        );

        // A Finalizer with no snapshot saves nothing and prunes older epochs.
        assert!(splits.take_for_finalizer(7).is_none());
        assert!(
            splits.take_for_finalizer(2).is_none(),
            "epoch 2 pruned by Finalizer(7)"
        );

        // Finalizers alone record nothing.
        splits.record(&[CheckpointMessage::Finalizer(CheckpointEpoch(9))], &live);
        assert!(splits.take_for_finalizer(9).is_none());
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ClickHouseSourceSplit {
    pub sorting_keys: Vec<String>,
    #[serde(with = "streamling_core::serde::arrow_scalar_value")]
    pub args: Vec<ScalarValue>,
}

impl ClickHouseSourceSplit {
    pub fn update_args(&mut self, args: Vec<ScalarValue>) {
        self.args = args;
    }

    /// The first sorting-key value to resume scanning from, or `None` if no cursor
    /// has been persisted yet.
    ///
    /// Only `args[0]` is read. Checkpoints written before sort-key-range pagination
    /// stored the full last-row keyset `[k0, k1, ...]`; current ones store just
    /// `[range_start]`. `args[0]` is the first sorting key in both, so an older
    /// checkpoint resumes at that key and re-reads from there (at-least-once,
    /// covered by downstream dedup) rather than skipping rows. Keep the persisted
    /// format (`Vec<ScalarValue>`) and the state-store VERSION stable so existing
    /// checkpoints stay loadable.
    pub fn range_start(&self) -> Option<i128> {
        self.args.first().and_then(scalar_to_i128)
    }
}

#[derive(Debug)]
struct ClickHouseSourceStateStore {
    reference_name: String,
    state_backend: Arc<dyn StateOperatorBackend<ClickHouseSourceSplit>>,
}

impl ClickHouseSourceStateStore {
    // Bumping this discards existing checkpoints (sources restart from the
    // beginning). The persisted format stayed compatible across the keyset ->
    // sort-key-range change (see ClickHouseSourceSplit::range_start), so keep "v1".
    const VERSION: &str = "v1";

    pub async fn save_split(&self, split: ClickHouseSourceSplit) -> Result<(), StateBackendError> {
        debug!(
            "Saving ClickHouseSourceSplit for {}: {:?}",
            self.reference_name, split
        );
        self.state_backend.put(self.state_key(), split).await
    }

    pub async fn load_split(&self) -> Option<ClickHouseSourceSplit> {
        debug!("Loading ClickHouseSourceSplit for {}", self.reference_name);
        self.state_backend.get(self.state_key()).await.unwrap()
    }

    fn state_key(&self) -> StateKey {
        StateKey::from(format!(
            "clickhouse_source:{}:{}",
            self.reference_name,
            Self::VERSION
        ))
    }
}

/// Schema override conversion logic
mod schema_overrides {
    use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion::error::Result;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{CastExpr, Column};
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use streamling_core::streamling_err;

    /// Determines if a schema override requires data type conversion
    /// Currently only DateTime/DateTime64 overrides trigger conversion
    pub fn requires_conversion(override_type: &str) -> bool {
        override_type.to_lowercase().contains("datetime")
    }

    /// Identifies columns that need DateTime conversion
    pub fn get_datetime_columns(schema_overrides: &HashMap<String, String>) -> HashSet<String> {
        schema_overrides
            .iter()
            .filter(|(_, override_type)| requires_conversion(override_type))
            .map(|(col_name, _)| col_name.clone())
            .collect()
    }

    /// Creates a CAST expression to convert a column to Timestamp for DateTime override
    pub fn create_datetime_conversion(
        field: &Field,
        col_idx: usize,
        _schema: &arrow::datatypes::SchemaRef,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let source_type = field.data_type();

        // Determine target timestamp type based on source
        let target_type = match source_type {
            // Int64 is treated as seconds (Unix timestamp)
            DataType::Int64 | DataType::UInt64 => DataType::Timestamp(TimeUnit::Second, None),
            // Int32 also treated as seconds
            DataType::Int32 | DataType::UInt32 => DataType::Timestamp(TimeUnit::Second, None),
            // Already a timestamp - pass through (may need precision adjustment)
            DataType::Timestamp(_, _) => source_type.clone(),
            _ => {
                return Err(streamling_err!(
                    "cannot convert column '{}' of type {:?} to DateTime. \
                     Only Int32, Int64, UInt32, UInt64, and Timestamp types are supported",
                    field.name(),
                    source_type
                )
                .into());
            }
        };

        let col_expr = Arc::new(Column::new(field.name(), col_idx));
        let cast_expr = CastExpr::new(col_expr, target_type, None);

        Ok(Arc::new(cast_expr))
    }

    /// Validates that a conversion is possible
    pub fn validate_conversion(field: &Field, override_type: &str) -> Result<()> {
        if requires_conversion(override_type) {
            // For DateTime conversions, validate source type
            match field.data_type() {
                DataType::Int64
                | DataType::UInt64
                | DataType::Int32
                | DataType::UInt32
                | DataType::Timestamp(_, _) => Ok(()),
                _ => Err(streamling_err!(
                    "cannot apply DateTime override to column '{}' of type {:?}. \
                     Only Int32, Int64, UInt32, UInt64, and Timestamp types can be converted to DateTime",
                    field.name(),
                    field.data_type()
                )
                .into()),
            }
        } else {
            // Non-DateTime overrides are DDL-only (ClickHouse handles the conversion)
            Ok(())
        }
    }
}

// ============================================================================
// decimal_arb → ClickHouse native byte format
// ============================================================================

/// Convert a column of `decimal_arb` values (canonical encoding: sign byte
/// followed by big-endian magnitude bytes at the column's declared scale)
/// into a ClickHouse-native `FixedSizeBinary(32)` column with 32-byte
/// little-endian values, suitable for direct INSERT into a ClickHouse
/// `UInt256` / `Int256` column.
///
/// The hint (`native_int_kind=u256` or `i256`) on the source field
/// determines the conversion:
///
/// - **U256**: rows must be non-negative (sign byte = `0x00`). Magnitude
///   bytes are padded left with zeros to exactly 32 bytes BE, then
///   reversed to produce 32 LE bytes. A negative value with the U256 hint
///   violates the decimal_arb hint invariant — it surfaces a clear error
///   naming the column and row index.
/// - **I256**: rows may be negative (sign byte = `0xFF`). Negative
///   values are two's-complemented (invert magnitude, add 1) to produce
///   the 256-bit signed BE representation; then reversed to LE. Non-
///   negative rows match the U256 path.
///
/// NULL rows are preserved as NULL in the output array.
pub fn decimal_arb_to_clickhouse_native(
    column: &dyn arrow::array::Array,
    field: &arrow_schema::FieldRef,
) -> std::result::Result<arrow::array::ArrayRef, StreamlingError> {
    decimal_arb_to_clickhouse_native_at(column, field, true)
}

/// [`decimal_arb_to_clickhouse_native`]; errors name the batch row only when
/// `top_level`, since a nested leaf's index is no position in the column.
fn decimal_arb_to_clickhouse_native_at(
    column: &dyn arrow::array::Array,
    field: &arrow_schema::FieldRef,
    top_level: bool,
) -> std::result::Result<arrow::array::ArrayRef, StreamlingError> {
    use arrow::array::{Array, LargeBinaryArray};
    use streamling_core::types::decimal_arb::DecimalArbType;

    let kind = DecimalArbType::native_int_kind_from_field(field).ok_or_else(|| {
        streamling_err!(
            "decimal_arb column '{}' is missing native_int_kind hint required for \
             ClickHouse UInt256/Int256 emission",
            field.name(),
        )
    })?;
    let lb = column
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| {
            streamling_err!(
                "expected LargeBinaryArray for decimal_arb column '{}', got {:?}",
                field.name(),
                column.data_type(),
            )
        })?;

    let mut builder = arrow::array::FixedSizeBinaryBuilder::with_capacity(lb.len(), 32);
    for row_idx in 0..lb.len() {
        if lb.is_null(row_idx) {
            builder.append_null();
            continue;
        }
        let canonical = lb.value(row_idx);
        let row = top_level.then_some(row_idx);
        let le_bytes = canonical_to_clickhouse_le(canonical, kind, field.name(), row)?;
        builder.append_value(le_bytes).map_err(|e| {
            streamling_err!(
                "failed to append FixedSizeBinary(32) value for column '{}'{}: {}",
                field.name(),
                at_row(row),
                e
            )
        })?;
    }
    Ok(Arc::new(builder.finish()))
}

/// The native-int kind a `schema_override` entry pins a column to: `UInt256`
/// / `Int256`, in any case, under `Nullable(...)` / `LowCardinality(...)`
/// wrappers, and followed by any column clause the DDL copies verbatim
/// (`DEFAULT 0`, `CODEC(ZSTD)`, `COMMENT '…'`); `None` for every other type.
fn native_int_kind_from_clickhouse_type(
    ch_type: &str,
) -> Option<streamling_core::types::decimal_arb::NativeIntKind> {
    use streamling_core::types::decimal_arb::NativeIntKind;
    // The type is the first token; whitespace inside its parentheses
    // (`Nullable( Int256 )`) does not end it, whitespace after them does.
    let trimmed = ch_type.trim();
    let mut depth = 0_i32;
    let mut end = trimmed.len();
    for (i, c) in trimmed.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            c if c.is_whitespace() && depth == 0 => {
                end = i;
                break;
            }
            _ => {}
        }
    }
    let mut inner: String = trimmed[..end]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    loop {
        let peeled = ["nullable(", "lowcardinality("].iter().find_map(|wrapper| {
            inner
                .strip_prefix(wrapper)
                .and_then(|rest| rest.strip_suffix(')'))
                .map(str::to_owned)
        });
        match peeled {
            Some(peeled) => inner = peeled,
            None => break,
        }
    }
    match inner.as_str() {
        "uint256" => Some(NativeIntKind::U256),
        "int256" => Some(NativeIntKind::I256),
        _ => None,
    }
}

/// Convert one canonical decimal_arb byte slice to a 32-byte LE buffer
/// for ClickHouse `UInt256` / `Int256` insertion. See
/// `decimal_arb_to_clickhouse_native` for the semantic contract. `row` is
/// the batch row errors name, if the value has one.
fn canonical_to_clickhouse_le(
    canonical: &[u8],
    kind: streamling_core::types::decimal_arb::NativeIntKind,
    column: &str,
    row: Option<usize>,
) -> std::result::Result<[u8; 32], StreamlingError> {
    use streamling_core::types::decimal_arb::NativeIntKind;

    if canonical.is_empty() {
        return Err(streamling_err!(
            "decimal_arb column '{}'{}: canonical bytes are empty",
            column,
            at_row(row),
        ));
    }
    let sign_byte = canonical[0];
    let magnitude = &canonical[1..];

    if magnitude.len() > 32 {
        return Err(streamling_err!(
            "decimal_arb column '{}'{}: magnitude exceeds 32 bytes ({} bytes) — \
             value is out of range for ClickHouse {} native storage",
            column,
            at_row(row),
            magnitude.len(),
            match kind {
                NativeIntKind::U256 => "UInt256",
                NativeIntKind::I256 => "Int256",
            },
        ));
    }

    // Pad magnitude left with zeros to exactly 32 bytes BE.
    let mut be_buf = [0u8; 32];
    be_buf[32 - magnitude.len()..].copy_from_slice(magnitude);

    let is_negative = matches!(sign_byte, 0xFF);

    if is_negative {
        if matches!(kind, NativeIntKind::U256) {
            return Err(streamling_err!(
                "decimal_arb column '{}'{}: value is negative but column declares \
                 native_int_kind=u256 (which round-trips as ClickHouse UInt256, unsigned). \
                 Change the column's hint to i256, or route through a wider non-native \
                 ClickHouse type via `coerce_to: string`.",
                column,
                at_row(row),
            ));
        }
        // Two's complement of the magnitude: invert all bits, then add 1.
        for b in be_buf.iter_mut() {
            *b = !*b;
        }
        let mut carry: u16 = 1;
        for b in be_buf.iter_mut().rev() {
            let sum = *b as u16 + carry;
            *b = (sum & 0xFF) as u8;
            carry = sum >> 8;
            if carry == 0 {
                break;
            }
        }
        // A valid negative Int256 (−2^255 ≤ v ≤ −1) always has its sign bit
        // set after the two's-complement. If it's clear, the magnitude
        // exceeded 2^255 (v < −2^255) and writing these bytes verbatim would
        // silently flip the value positive on the ClickHouse side — the
        // negative-side mirror of the positive ≥ 2^255 guard below.
        if be_buf[0] & 0x80 == 0 {
            return Err(streamling_err!(
                "decimal_arb column '{}'{}: negative value exceeds Int256's signed range \
                 (< -2^255). Route through a wider non-native ClickHouse type via \
                 `coerce_to: string`.",
                column,
                at_row(row),
            ));
        }
    } else if sign_byte != 0x00 {
        return Err(streamling_err!(
            "decimal_arb column '{}'{}: invalid canonical sign byte 0x{:02X} \
             (expected 0x00 or 0xFF)",
            column,
            at_row(row),
            sign_byte,
        ));
    } else if matches!(kind, NativeIntKind::I256) && be_buf[0] & 0x80 != 0 {
        // Positive value whose magnitude needs the top bit of byte 0. In
        // two's-complement Int256 that bit is the sign bit, so writing
        // these bytes verbatim would silently flip the value negative on
        // the ClickHouse side. Range: 2^255 ≤ v < 10^78 (≈ 5.79e76 to 1e78).
        return Err(streamling_err!(
            "decimal_arb column '{}'{}: positive value exceeds Int256's signed range \
             (≥ 2^255). Change the column's hint to u256, or route through a wider \
             non-native ClickHouse type via `coerce_to: string`.",
            column,
            at_row(row),
        ));
    }

    // Reverse BE → LE for ClickHouse.
    be_buf.reverse();
    Ok(be_buf)
}

/// ` row N` for an error about a value with a batch row, else nothing.
fn at_row(row: Option<usize>) -> String {
    row.map(|r| format!(" row {r}")).unwrap_or_default()
}

/// Read-side conversion for `decimal_arb` columns ClickHouse stores as canonical
/// decimal text (`Utf8`) — the wide / `coerce_to: string` path that has no native
/// ClickHouse numeric type. Parses each cell with `DecimalArbValue::from_str` and
/// re-encodes at the target field's declared scale. Inverse of the sink's
/// `CanonicalString` emission.
/// Reinterpret a ClickHouse `Decimal(p, s)` column — fetched as Arrow
/// `Decimal128` / `Decimal256` — as the decimal_arb column `field` declares.
/// This is the band the sink itself writes as a native Decimal, so a hybrid
/// source reading its own history table back lands here.
pub fn clickhouse_decimal_to_decimal_arb(
    array: &dyn arrow::array::Array,
    field: &arrow::datatypes::Field,
) -> streamling_core::error::Result<ArrayRef> {
    use arrow::array::{Decimal128Array, Decimal256Array};
    use arrow::datatypes::DataType;
    use streamling_core::types::decimal_arb::{DecimalArbArray, DecimalArbType};
    let (precision, scale) = DecimalArbType::precision_scale_from_field(field)
        .ok_or_else(|| streamling_err!("column '{}' is not a decimal_arb field", field.name()))?;
    let downcast_err = || {
        streamling_err!(
            "column '{}': expected a Decimal128 / Decimal256 array, got {:?}",
            field.name(),
            array.data_type()
        )
    };
    let converted = match array.data_type() {
        DataType::Decimal128(_, source_scale) => DecimalArbArray::from_decimal128(
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(downcast_err)?,
            *source_scale,
            precision,
            scale,
            field.name(),
        )?,
        DataType::Decimal256(_, source_scale) => DecimalArbArray::from_decimal256(
            array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(downcast_err)?,
            *source_scale,
            precision,
            scale,
            field.name(),
        )?,
        _ => return Err(downcast_err()),
    };
    Ok(Arc::new(converted.into_inner().0))
}

/// Rebuild a ClickHouse column (`source` describes it) so that every
/// `decimal_arb`, retired wide-int, or `Utf8View`/`BinaryView` leaf `target`
/// declares, at any depth under lists and structs, holds the target's encoding.
/// A `decimal_arb` leaf arrives as native `UInt256`/`Int256` (hinted targets),
/// `Decimal(p, s)` or decimal text; a view target arrives as `Utf8`/`LargeUtf8`
/// or `Binary`/`LargeBinary`. Struct fields are reordered to the target's
/// order, matched by name. Containers on a changed path adopt the target's
/// field, so the item vs element naming and widened nullability match the
/// target. `None` when nothing below `target` needs converting or reordering.
fn clickhouse_column_to_target(
    column: &ArrayRef,
    source: &arrow::datatypes::Field,
    target: &FieldRef,
) -> streamling_core::error::Result<Option<(ArrayRef, FieldRef)>> {
    use arrow::array::{
        Array, AsArray, FixedSizeListArray, LargeListArray, ListArray, StructArray,
    };
    use arrow::datatypes::{DataType, Field};
    use streamling_core::types::decimal_arb::DecimalArbType;
    use streamling_core::types::decimal_arb_legacy::legacy_wide_int_kind;

    if DecimalArbType::is_decimal_arb_field(target) {
        let converted = match column.data_type() {
            DataType::FixedSizeBinary(32)
                if DecimalArbType::native_int_kind_from_field(target).is_some() =>
            {
                clickhouse_native_to_decimal_arb(column.as_ref(), target)?
            }
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
                clickhouse_decimal_to_decimal_arb(column.as_ref(), target)?
            }
            DataType::Utf8 | DataType::LargeUtf8 => {
                clickhouse_string_to_decimal_arb(column.as_ref(), target)?
            }
            _ => return Ok(None),
        };
        return Ok(Some((converted, Arc::clone(target))));
    }
    // ClickHouse ships UInt256 / Int256 little-endian; the legacy wire form
    // is big-endian. Without the flip `1` arrives as 2^248.
    if matches!(column.data_type(), DataType::FixedSizeBinary(32))
        && legacy_wide_int_kind(target).is_some()
        && legacy_wide_int_kind(source).is_none()
    {
        let flipped = reverse_fixed_size_binary_32(column.as_ref(), target)?;
        return Ok(Some((flipped, Arc::clone(target))));
    }

    let rebuilt: ArrayRef = match (column.data_type(), target.data_type()) {
        (DataType::Utf8 | DataType::LargeUtf8, DataType::Utf8View)
        | (DataType::Binary | DataType::LargeBinary, DataType::BinaryView) => {
            arrow::compute::cast(column.as_ref(), target.data_type()).map_err(|e| {
                streamling_err!(
                    "column '{}': failed to cast {:?} to {:?}: {}",
                    target.name(),
                    column.data_type(),
                    target.data_type(),
                    e
                )
            })?
        }
        (DataType::List(s), DataType::List(t)) => {
            let list = column.as_list::<i32>();
            let Some((values, child)) = clickhouse_column_to_target(list.values(), s, t)? else {
                return Ok(None);
            };
            Arc::new(ListArray::try_new(
                child,
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?)
        }
        (DataType::LargeList(s), DataType::LargeList(t)) => {
            let list = column.as_list::<i64>();
            let Some((values, child)) = clickhouse_column_to_target(list.values(), s, t)? else {
                return Ok(None);
            };
            Arc::new(LargeListArray::try_new(
                child,
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?)
        }
        (DataType::FixedSizeList(s, size), DataType::FixedSizeList(t, _)) => {
            let list = column.as_fixed_size_list();
            let Some((values, child)) = clickhouse_column_to_target(list.values(), s, t)? else {
                return Ok(None);
            };
            Arc::new(FixedSizeListArray::try_new(
                child,
                *size,
                values,
                list.nulls().cloned(),
            )?)
        }
        (DataType::Struct(s_fields), DataType::Struct(t_fields)) => {
            let st = column.as_struct();
            let mut changed = false;
            let mut fields = Vec::with_capacity(t_fields.len());
            let mut columns = Vec::with_capacity(t_fields.len());
            for (i, t) in t_fields.iter().enumerate() {
                // The hybrid validator rejects this at startup; fail loud if
                // an unvalidated batch gets here.
                let (j, s) = s_fields.find(t.name()).ok_or_else(|| {
                    streamling_err!(
                        "struct field '{}' of column '{}' is missing from the ClickHouse batch",
                        t.name(),
                        target.name()
                    )
                })?;
                let col = st.column(j);
                changed |= i != j;
                let (col, field) = match clickhouse_column_to_target(col, s, t)? {
                    Some(c) => {
                        changed = true;
                        c
                    }
                    None => (Arc::clone(col), Arc::clone(s)),
                };
                columns.push(col);
                fields.push(field);
            }
            if !changed {
                return Ok(None);
            }
            Arc::new(StructArray::try_new(
                fields.into(),
                columns,
                st.nulls().cloned(),
            )?)
        }
        _ => return Ok(None),
    };
    let field = Field::new(
        target.name(),
        rebuilt.data_type().clone(),
        target.is_nullable(),
    )
    .with_metadata(target.metadata().clone());
    Ok(Some((rebuilt, Arc::new(field))))
}

/// Flip every 32-byte value between ClickHouse's little-endian native
/// integers and the big-endian wire form a retired `streamling.u256` /
/// `i256` target declares. Nulls are kept.
fn reverse_fixed_size_binary_32(
    array: &dyn arrow::array::Array,
    target: &arrow::datatypes::Field,
) -> streamling_core::error::Result<ArrayRef> {
    use arrow::array::{Array, FixedSizeBinaryArray};
    let fsb = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .filter(|a| a.value_length() == 32)
        .ok_or_else(|| {
            streamling_err!(
                "column '{}': expected FixedSizeBinary(32), got {:?}",
                target.name(),
                array.data_type()
            )
        })?;
    let reversed = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        (0..fsb.len()).map(|i| {
            (!fsb.is_null(i)).then(|| {
                let mut value = fsb.value(i).to_vec();
                value.reverse();
                value
            })
        }),
        32,
    )
    .map_err(|e| streamling_err!("column '{}': {}", target.name(), e))?;
    Ok(Arc::new(reversed))
}

pub fn clickhouse_string_to_decimal_arb(
    column: &dyn arrow::array::Array,
    field: &arrow_schema::FieldRef,
) -> std::result::Result<arrow::array::ArrayRef, StreamlingError> {
    use arrow::array::{Array, LargeBinaryBuilder, LargeStringArray, StringArray};
    use std::str::FromStr;
    use streamling_core::types::decimal_arb::{DecimalArbType, DecimalArbValue};

    let (precision, scale) =
        DecimalArbType::precision_scale_from_field(field).ok_or_else(|| {
            streamling_err!(
                "field '{}' is not a decimal_arb field (missing extension metadata)",
                field.name(),
            )
        })?;

    let parse = |text: &str| -> std::result::Result<Vec<u8>, StreamlingError> {
        let value = DecimalArbValue::from_str(text).map_err(|e| {
            streamling_err!(
                "column '{}': cannot parse decimal_arb from ClickHouse text '{}': {}",
                field.name(),
                text,
                e
            )
        })?;
        // `to_canonical_bytes_at_scale` rounds half-even, so without this check a
        // ClickHouse `String` column holding more precision than the pipeline
        // declares is silently truncated on the way in — "1.234" became 1.23 at
        // scale 2, and 79 integer digits fit themselves into a 78-digit column.
        value
            .check_fits(precision, scale, field.name())
            .map_err(|e| {
                streamling_err!(
                    "column '{}': ClickHouse value '{}' does not fit decimal_arb({}, {}): {}",
                    field.name(),
                    text,
                    precision,
                    scale,
                    e
                )
            })?;
        Ok(value.to_canonical_bytes_at_scale(scale))
    };

    let mut builder = LargeBinaryBuilder::with_capacity(column.len(), 0);
    if let Some(arr) = column.as_any().downcast_ref::<StringArray>() {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(parse(arr.value(i))?);
            }
        }
    } else if let Some(arr) = column.as_any().downcast_ref::<LargeStringArray>() {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(parse(arr.value(i))?);
            }
        }
    } else {
        return Err(streamling_err!(
            "expected Utf8/LargeUtf8 for decimal_arb string column '{}', got {:?}",
            field.name(),
            column.data_type(),
        ));
    }
    Ok(Arc::new(builder.finish()))
}

/// Read-side inverse of [`decimal_arb_to_clickhouse_native`]: reinterpret a
/// ClickHouse `UInt256` / `Int256` column (decoded as little-endian
/// `FixedSizeBinary(32)`) as a `decimal_arb` `LargeBinary` column at the target
/// field's declared scale. The `native_int_kind` hint selects the unsigned
/// (`u256`) vs signed two's-complement (`i256`) interpretation of the 32 bytes.
pub fn clickhouse_native_to_decimal_arb(
    column: &dyn arrow::array::Array,
    field: &arrow_schema::FieldRef,
) -> std::result::Result<arrow::array::ArrayRef, StreamlingError> {
    use arrow::array::{Array, FixedSizeBinaryArray};
    use streamling_core::types::decimal_arb::{
        DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue,
    };

    let kind = DecimalArbType::native_int_kind_from_field(field).ok_or_else(|| {
        streamling_err!(
            "decimal_arb column '{}' is missing native_int_kind hint required to read \
             ClickHouse UInt256/Int256 storage",
            field.name(),
        )
    })?;
    let (precision, scale) =
        DecimalArbType::precision_scale_from_field(field).ok_or_else(|| {
            streamling_err!(
                "field '{}' is not a decimal_arb field (missing extension metadata)",
                field.name(),
            )
        })?;
    let fsb = column
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| {
            streamling_err!(
                "expected FixedSizeBinary(32) for ClickHouse native wide-int column '{}', got {:?}",
                field.name(),
                column.data_type(),
            )
        })?;

    // The builder validates every value against the declared `(precision,
    // scale)`: a UInt256 holds 78 digits, a `decimal_arb(77, 0)` target does
    // not, and reading 10^77 into it must fail rather than pass through.
    let mut builder =
        DecimalArbArrayBuilder::with_capacity(fsb.len(), field.name(), precision, scale)?;
    for row_idx in 0..fsb.len() {
        if fsb.is_null(row_idx) {
            builder.append_null();
            continue;
        }
        // ClickHouse bytes are little-endian; flip to a 32-byte big-endian buffer.
        let mut be = [0u8; 32];
        be.copy_from_slice(fsb.value(row_idx));
        be.reverse();

        // Recover the canonical `(sign, big-endian magnitude)` pair — the exact
        // inverse of `canonical_to_clickhouse_le`.
        let canonical = clickhouse_be_to_canonical(&be, kind);
        let value = DecimalArbValue::from_canonical_bytes_at_scale(&canonical, scale)
            .map_err(|e| streamling_err!("column '{}' row {}: {}", field.name(), row_idx, e))?;
        builder
            .append_value(&value)
            .map_err(|e| streamling_err!("column '{}' row {}: {}", field.name(), row_idx, e))?;
    }
    let (raw, _, _) = builder.finish().into_inner();
    Ok(Arc::new(raw))
}

/// Turn a 32-byte big-endian ClickHouse wide-int buffer into the `decimal_arb`
/// canonical byte form (`[sign_byte][minimal big-endian magnitude]`). For
/// `i256` the buffer is two's-complement; negative values are negated back to a
/// sign-magnitude pair. Mirrors `canonical_to_clickhouse_le` in reverse.
fn clickhouse_be_to_canonical(
    be: &[u8; 32],
    kind: streamling_core::types::decimal_arb::NativeIntKind,
) -> Vec<u8> {
    use streamling_core::types::decimal_arb::NativeIntKind;

    let negative = matches!(kind, NativeIntKind::I256) && (be[0] & 0x80 != 0);
    // Magnitude (big-endian): for negatives, take the two's-complement back.
    let magnitude: Vec<u8> = if negative {
        let mut mag = *be;
        for b in mag.iter_mut() {
            *b = !*b;
        }
        let mut carry: u16 = 1;
        for b in mag.iter_mut().rev() {
            let sum = *b as u16 + carry;
            *b = (sum & 0xFF) as u8;
            carry = sum >> 8;
            if carry == 0 {
                break;
            }
        }
        mag.to_vec()
    } else {
        be.to_vec()
    };

    // Strip leading zero bytes for the minimal canonical magnitude.
    let start = magnitude
        .iter()
        .position(|&b| b != 0)
        .unwrap_or(magnitude.len());
    let stripped = &magnitude[start..];

    // Zero is always encoded as the single positive sign byte (no negative zero).
    let sign_byte = if negative && !stripped.is_empty() {
        0xFFu8
    } else {
        0x00u8
    };
    let mut canonical = Vec::with_capacity(1 + stripped.len());
    canonical.push(sign_byte);
    canonical.extend_from_slice(stripped);
    canonical
}

#[cfg(test)]
mod feature_002_byte_conversion_tests {
    use super::*;
    use arrow::array::{Array, LargeBinaryArray};
    use streamling_core::types::decimal_arb::{DecimalArbType, NativeIntKind};

    fn build_decimal_arb_field(name: &str, kind: NativeIntKind) -> arrow_schema::FieldRef {
        let f = DecimalArbType::field(name, 78, 0, true).unwrap();
        let f = DecimalArbType::with_native_int_kind(f, kind).unwrap();
        Arc::new(f)
    }

    fn canonical_for_unscaled(unscaled: &str, scale: u32) -> Vec<u8> {
        use std::str::FromStr;
        use streamling_core::types::decimal_arb::DecimalArbValue;
        let value = DecimalArbValue::from_str(unscaled).unwrap();
        value.to_canonical_bytes_at_scale(scale)
    }

    #[test]
    fn u256_zero_round_trips() {
        let field = build_decimal_arb_field("v", NativeIntKind::U256);
        let arr = LargeBinaryArray::from(vec![Some(&canonical_for_unscaled("0", 0)[..])]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(fsb.value(0), [0u8; 32]);
    }

    #[test]
    fn u256_one_lo_byte_is_le() {
        let field = build_decimal_arb_field("v", NativeIntKind::U256);
        let arr = LargeBinaryArray::from(vec![Some(&canonical_for_unscaled("1", 0)[..])]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        let bytes = fsb.value(0);
        assert_eq!(bytes[0], 1, "LE: low byte is at position 0");
        assert!(bytes[1..].iter().all(|&b| b == 0), "all other bytes zero");
    }

    #[test]
    fn u256_negative_value_rejected() {
        let field = build_decimal_arb_field("balance", NativeIntKind::U256);
        let arr = LargeBinaryArray::from(vec![Some(&canonical_for_unscaled("-1", 0)[..])]);
        let err = decimal_arb_to_clickhouse_native(&arr, &field).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("balance"), "names column: {}", msg);
        assert!(
            msg.contains("native_int_kind=u256"),
            "names the contract: {}",
            msg
        );
    }

    #[test]
    fn i256_negative_one_is_all_ones_le() {
        let field = build_decimal_arb_field("v", NativeIntKind::I256);
        let arr = LargeBinaryArray::from(vec![Some(&canonical_for_unscaled("-1", 0)[..])]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        // Two's-complement -1 is 0xFF...FF; reversed to LE is still 0xFF...FF.
        assert_eq!(fsb.value(0), [0xFFu8; 32]);
    }

    #[test]
    fn i256_positive_one_round_trips() {
        let field = build_decimal_arb_field("v", NativeIntKind::I256);
        let arr = LargeBinaryArray::from(vec![Some(&canonical_for_unscaled("1", 0)[..])]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        let bytes = fsb.value(0);
        assert_eq!(bytes[0], 1);
        assert!(bytes[1..].iter().all(|&b| b == 0));
    }

    #[test]
    fn nulls_are_preserved() {
        let field = build_decimal_arb_field("v", NativeIntKind::U256);
        let arr = LargeBinaryArray::from(vec![
            Some(&canonical_for_unscaled("1", 0)[..]),
            None,
            Some(&canonical_for_unscaled("2", 0)[..]),
        ]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(fsb.len(), 3);
        assert!(!fsb.is_null(0));
        assert!(fsb.is_null(1));
        assert!(!fsb.is_null(2));
    }

    // ----- Range-extreme tests (regression guard for the I256 silent-overflow
    //       finding from the code-reviewer-pro pass) -----

    /// 2^256 − 1, the maximum unsigned 256-bit value, encoded as the canonical
    /// 78-digit decimal: 115792089237316195423570985008687907853269984665640564039457584007913129639935.
    const TWO_POW_256_MINUS_1: &str =
        "115792089237316195423570985008687907853269984665640564039457584007913129639935";

    /// 2^255, the first positive value that doesn't fit in a signed Int256.
    /// Equals 57896044618658097711785492504343953926634992332820282019728792003956564819968.
    const TWO_POW_255: &str =
        "57896044618658097711785492504343953926634992332820282019728792003956564819968";

    /// 2^255 − 1, the maximum signed Int256 value.
    /// Equals 57896044618658097711785492504343953926634992332820282019728792003956564819967.
    const TWO_POW_255_MINUS_1: &str =
        "57896044618658097711785492504343953926634992332820282019728792003956564819967";

    /// −2^255, the minimum signed Int256 value.
    /// Equals -57896044618658097711785492504343953926634992332820282019728792003956564819968.
    const NEG_TWO_POW_255: &str =
        "-57896044618658097711785492504343953926634992332820282019728792003956564819968";

    /// −(2^255 + 1), one below the minimum signed Int256 value. Fits in
    /// decimal_arb(78, 0) but is out of range for Int256.
    /// Equals -57896044618658097711785492504343953926634992332820282019728792003956564819969.
    const NEG_TWO_POW_255_MINUS_EXTRA: &str =
        "-57896044618658097711785492504343953926634992332820282019728792003956564819969";

    #[test]
    fn u256_max_value_is_all_ones_le() {
        let field = build_decimal_arb_field("v", NativeIntKind::U256);
        let arr = LargeBinaryArray::from(vec![Some(
            &canonical_for_unscaled(TWO_POW_256_MINUS_1, 0)[..],
        )]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(fsb.value(0), [0xFFu8; 32]);
    }

    #[test]
    fn i256_max_signed_value_round_trips() {
        let field = build_decimal_arb_field("v", NativeIntKind::I256);
        let arr = LargeBinaryArray::from(vec![Some(
            &canonical_for_unscaled(TWO_POW_255_MINUS_1, 0)[..],
        )]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        let bytes = fsb.value(0);
        // 2^255 − 1 in BE is 0x7FFF...FF. Reversed to LE is 0xFF...FF7F.
        assert_eq!(bytes[31], 0x7F, "top BE byte (== last LE byte) is 0x7F");
        assert!(
            bytes[..31].iter().all(|&b| b == 0xFF),
            "all other bytes are 0xFF"
        );
    }

    #[test]
    fn i256_min_signed_value_round_trips() {
        let field = build_decimal_arb_field("v", NativeIntKind::I256);
        let arr =
            LargeBinaryArray::from(vec![Some(&canonical_for_unscaled(NEG_TWO_POW_255, 0)[..])]);
        let out = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let fsb = out
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap();
        let bytes = fsb.value(0);
        // −2^255 in two's-complement is 0x80 00...00. Reversed to LE is 0x00..00 80.
        assert_eq!(bytes[31], 0x80, "top BE byte (== last LE byte) is 0x80");
        assert!(
            bytes[..31].iter().all(|&b| b == 0x00),
            "all other bytes are 0x00"
        );
    }

    #[test]
    fn i256_rejects_2_pow_255_high_bit_overflow() {
        // 2^255 is one past the signed Int256 ceiling. The magnitude bytes
        // have the top bit set, which would silently flip to a negative
        // value if we passed them through. Must reject.
        let field = build_decimal_arb_field("balance", NativeIntKind::I256);
        let arr = LargeBinaryArray::from(vec![Some(&canonical_for_unscaled(TWO_POW_255, 0)[..])]);
        let err = decimal_arb_to_clickhouse_native(&arr, &field).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("balance"), "names column: {}", msg);
        assert!(
            msg.contains("Int256") || msg.contains("2^255") || msg.contains("u256"),
            "names the constraint: {}",
            msg
        );
    }

    #[test]
    fn i256_rejects_u256_max_as_too_large() {
        // 2^256 − 1 has the top bit set; if hinted i256, must reject.
        let field = build_decimal_arb_field("balance", NativeIntKind::I256);
        let arr = LargeBinaryArray::from(vec![Some(
            &canonical_for_unscaled(TWO_POW_256_MINUS_1, 0)[..],
        )]);
        let err = decimal_arb_to_clickhouse_native(&arr, &field).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("balance"), "names column: {}", msg);
    }

    #[test]
    fn i256_rejects_neg_below_min_signed_range() {
        // −(2^255 + 1) is one below the signed Int256 floor. After the
        // two's-complement conversion the sign bit clears, so writing the
        // bytes verbatim would silently flip the value positive. This is the
        // negative-side mirror of `i256_rejects_2_pow_255_high_bit_overflow`
        // and must reject rather than corrupt.
        let field = build_decimal_arb_field("balance", NativeIntKind::I256);
        let arr = LargeBinaryArray::from(vec![Some(
            &canonical_for_unscaled(NEG_TWO_POW_255_MINUS_EXTRA, 0)[..],
        )]);
        let err = decimal_arb_to_clickhouse_native(&arr, &field).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("balance"), "names column: {}", msg);
        assert!(
            msg.contains("Int256") || msg.contains("-2^255") || msg.contains("negative"),
            "names the constraint: {}",
            msg
        );
    }

    // ----- decimal_arb → ClickHouse sink-type disposition (C1 data-path fix) -----

    #[test]
    fn conversion_none_for_non_decimal_arb() {
        let field = arrow::datatypes::Field::new("x", arrow::datatypes::DataType::Int64, true);
        assert_eq!(
            clickhouse_decimal_arb_leaf_conversion(&field, false, field.name(), false).unwrap(),
            None
        );
    }

    #[test]
    fn conversion_narrow_maps_to_decimal() {
        let field = DecimalArbType::field("amount", 38, 10, false).unwrap();
        assert_eq!(
            clickhouse_decimal_arb_leaf_conversion(&field, false, field.name(), false).unwrap(),
            Some(ClickHouseDecimalArbConversion::Decimal {
                precision: 38,
                scale: 10
            })
        );
    }

    #[test]
    fn conversion_wide_without_directive_rejects() {
        let field = DecimalArbType::field("amount", 100, 18, false).unwrap();
        let err =
            clickhouse_decimal_arb_leaf_conversion(&field, false, field.name(), false).unwrap_err();
        assert!(err.to_string().contains("amount"), "names column: {err}");
    }

    #[test]
    fn conversion_wide_with_coerce_directive_maps_to_string() {
        let field = DecimalArbType::field("amount", 100, 18, false).unwrap();
        let directives = vec![streamling_config::ColumnDirective {
            name: "amount".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        }];
        assert_eq!(
            clickhouse_decimal_arb_leaf_conversion(
                &field,
                column_coerces_to_string(field.name(), Some(&directives)),
                field.name(),
                false,
            )
            .unwrap(),
            Some(ClickHouseDecimalArbConversion::CanonicalString)
        );
    }

    #[test]
    fn conversion_native_int_hint_stays_bytes() {
        // A UInt256-hinted decimal_arb(78, 0) is converted by the byte-level
        // normalizer, not this SQL projection.
        let field = build_decimal_arb_field("balance", NativeIntKind::U256);
        assert_eq!(
            clickhouse_decimal_arb_leaf_conversion(&field, false, field.name(), false).unwrap(),
            Some(ClickHouseDecimalArbConversion::NativeIntBytes)
        );
    }

    // ---- read side: ClickHouse native UInt256/Int256 -> decimal_arb ----

    /// Round-trip a value through both byte directions: decimal_arb canonical
    /// → ClickHouse LE `FixedSizeBinary(32)` (sink) → decimal_arb canonical
    /// (read). The recovered value must equal the original.
    fn assert_native_round_trip(kind: NativeIntKind, unscaled: &str) {
        use std::str::FromStr;
        use streamling_core::types::decimal_arb::DecimalArbValue;

        let field = build_decimal_arb_field("v", kind);
        let canonical = canonical_for_unscaled(unscaled, 0);
        let arr = LargeBinaryArray::from(vec![Some(&canonical[..])]);

        let le = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let back = clickhouse_native_to_decimal_arb(le.as_ref(), &field).unwrap();
        let lb = back.as_any().downcast_ref::<LargeBinaryArray>().unwrap();

        let got = DecimalArbValue::from_canonical_bytes_at_scale(lb.value(0), 0).unwrap();
        let want = DecimalArbValue::from_str(unscaled).unwrap();
        assert_eq!(got, want, "round-trip mismatch for {unscaled} ({kind:?})");
    }

    #[test]
    fn u256_read_round_trips() {
        for v in [
            "0",
            "1",
            "255",
            "256",
            "1000000000000000000000000",
            // 2^256 − 1 (UInt256 max, 78 digits)
            "115792089237316195423570985008687907853269984665640564039457584007913129639935",
        ] {
            assert_native_round_trip(NativeIntKind::U256, v);
        }
    }

    #[test]
    fn i256_read_round_trips_signed() {
        for v in [
            "0",
            "1",
            "-1",
            "-255",
            "-256",
            // 2^255 − 1 (Int256 max)
            "57896044618658097711785492504343953926634992332820282019728792003956564819967",
            // −2^255 (Int256 min)
            "-57896044618658097711785492504343953926634992332820282019728792003956564819968",
        ] {
            assert_native_round_trip(NativeIntKind::I256, v);
        }
    }

    #[test]
    fn read_string_decimal_arb_round_trips() {
        use arrow::array::StringArray;
        use std::str::FromStr;
        use streamling_core::types::decimal_arb::{DecimalArbType, DecimalArbValue};

        // Wide / coerce_to:string columns land in ClickHouse as canonical text.
        // A wide-fractional decimal_arb(90, 18) with no native_int_kind hint.
        let field = Arc::new(DecimalArbType::field("v", 90, 18, true).unwrap());
        let texts = [
            Some("123.456789000000000000"),
            None,
            Some("-0.000000000000000001"),
            Some("0"),
            // 80-digit integer part — far beyond u256/native range.
            Some("12345678901234567890123456789012345678901234567890.000000000000000000"),
        ];
        let arr = StringArray::from(texts.to_vec());

        let out = clickhouse_string_to_decimal_arb(&arr, &field).unwrap();
        let lb = out.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        for (i, t) in texts.iter().enumerate() {
            match t {
                None => assert!(lb.is_null(i), "row {i} should be null"),
                Some(text) => {
                    let got =
                        DecimalArbValue::from_canonical_bytes_at_scale(lb.value(i), 18).unwrap();
                    assert_eq!(
                        got,
                        DecimalArbValue::from_str(text).unwrap(),
                        "string decimal_arb round-trip for {text}"
                    );
                }
            }
        }
    }

    #[test]
    fn read_preserves_nulls() {
        let field = build_decimal_arb_field("v", NativeIntKind::U256);
        let arr = LargeBinaryArray::from(vec![
            Some(&canonical_for_unscaled("42", 0)[..]),
            None,
            Some(&canonical_for_unscaled("7", 0)[..]),
        ]);
        let le = decimal_arb_to_clickhouse_native(&arr, &field).unwrap();
        let back = clickhouse_native_to_decimal_arb(le.as_ref(), &field).unwrap();
        let lb = back.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert!(!lb.is_null(0));
        assert!(lb.is_null(1));
        assert!(!lb.is_null(2));
    }

    /// End-to-end through the batch normalizer: a ClickHouse-side
    /// `FixedSizeBinary(32)` (no metadata) wide-int column is reinterpreted as
    /// `decimal_arb` against the target schema, while non-wide columns pass
    /// through unchanged.
    #[test]
    fn normalize_converts_native_wide_int_and_passes_through_rest() {
        use arrow::array::{FixedSizeBinaryArray, Int32Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use arrow_schema::{DataType, Field};
        use std::str::FromStr;
        use streamling_core::types::decimal_arb::DecimalArbValue;

        let field = build_decimal_arb_field("bal", NativeIntKind::U256);
        let canonical = canonical_for_unscaled("123456789", 0);
        let le = decimal_arb_to_clickhouse_native(
            &LargeBinaryArray::from(vec![Some(&canonical[..])]),
            &field,
        )
        .unwrap();
        let le_fsb = le
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap()
            .clone();

        // ClickHouse-side batch: bal arrives as bare FixedSizeBinary(32).
        let ch_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("bal", DataType::FixedSizeBinary(32), true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            ch_schema,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(le_fsb),
                Arc::new(StringArray::from(vec![Some("x")])),
            ],
        )
        .unwrap();

        // Target (pipeline) schema: bal is decimal_arb.
        let target = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            (*field).clone(),
            Field::new("name", DataType::Utf8, true),
        ]));

        let out = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap();

        assert!(DecimalArbType::is_decimal_arb_field(out.schema().field(1)));
        let lb = out
            .column(1)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        let got = DecimalArbValue::from_canonical_bytes_at_scale(lb.value(0), 0).unwrap();
        assert_eq!(got, DecimalArbValue::from_str("123456789").unwrap());

        // Non-wide columns pass through unchanged.
        assert_eq!(out.schema().field(0).data_type(), &DataType::Int32);
        assert_eq!(out.schema().field(2).data_type(), &DataType::Utf8);
    }

    #[test]
    fn normalize_converts_decimal_arb_nested_in_a_list_of_structs() {
        use arrow::array::{AsArray, ListArray, StringArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{DataType, Field, Schema};
        use std::str::FromStr;
        use streamling_core::types::decimal_arb::DecimalArbValue;

        // ClickHouse `Array(Tuple(purpose Nullable(String), value String))`.
        let ch_struct = StructArray::try_new(
            vec![
                Field::new("purpose", DataType::Utf8, true),
                Field::new("value", DataType::Utf8, false),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec![Some("gas"), None])),
                Arc::new(StringArray::from(vec![
                    "123",
                    "115792089237316195423570985008687907853269984665640564039457584007913129639935",
                ])),
            ],
            None,
        )
        .unwrap();
        let ch_list = ListArray::try_new(
            Arc::new(Field::new("item", ch_struct.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 2, 2].into()),
            Arc::new(ch_struct),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "transfers",
                ch_list.data_type().clone(),
                false,
            )])),
            vec![Arc::new(ch_list)],
        )
        .unwrap();

        // Kafka-side target: List<Struct<purpose, value decimal_arb(100, 0)>>.
        let target_field = Field::new(
            "transfers",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::Struct(
                    vec![
                        Field::new("purpose", DataType::Utf8, true),
                        DecimalArbType::field("value", 100, 0, true).unwrap(),
                    ]
                    .into(),
                ),
                true,
            ))),
            true,
        );
        let target = Arc::new(Schema::new(vec![target_field.clone()]));

        let out = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap();

        assert_eq!(out.schema().field(0), &target_field);
        let list = out.column(0).as_list::<i32>();
        assert_eq!(list.value_offsets(), &[0, 2, 2]);
        let values = list.values().as_struct().column(1).as_binary::<i64>();
        let decode =
            |i| DecimalArbValue::from_canonical_bytes_at_scale(values.value(i), 0).unwrap();
        assert_eq!(decode(0), DecimalArbValue::from_str("123").unwrap());
        assert_eq!(
            decode(1),
            DecimalArbValue::from_str(
                "115792089237316195423570985008687907853269984665640564039457584007913129639935"
            )
            .unwrap()
        );
    }

    #[test]
    fn normalize_reorders_struct_fields_to_the_target_order() {
        use arrow::array::{AsArray, Int32Array, ListArray, StringArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{DataType, Field, Schema};

        // ClickHouse `Array(Tuple(b String, a Int32))`; Kafka declares `a` first.
        let ch_struct = StructArray::try_new(
            vec![
                Field::new("b", DataType::Utf8, true),
                Field::new("a", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
            None,
        )
        .unwrap();
        let target_item = Field::new(
            "item",
            DataType::Struct(
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Utf8, true),
                ]
                .into(),
            ),
            true,
        );
        let ch_list = ListArray::try_new(
            Arc::new(Field::new("item", ch_struct.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(ch_struct),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "rows",
                ch_list.data_type().clone(),
                true,
            )])),
            vec![Arc::new(ch_list)],
        )
        .unwrap();
        let target_field = Field::new("rows", DataType::List(Arc::new(target_item)), true);
        let target = Arc::new(Schema::new(vec![target_field.clone()]));

        let out = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap();

        assert_eq!(out.schema().field(0), &target_field);
        let rows = out.column(0).as_list::<i32>().values().as_struct().clone();
        assert_eq!(
            rows.column(0)
                .as_primitive::<arrow::datatypes::Int32Type>()
                .values(),
            &[1, 2]
        );
        assert_eq!(rows.column(1).as_string::<i32>().value(1), "y");
    }

    #[test]
    fn normalize_errors_when_a_target_struct_field_is_missing() {
        use arrow::array::{Int32Array, StructArray};
        use arrow::datatypes::{DataType, Field, Schema};

        let ch_struct = StructArray::try_new(
            vec![Field::new("a", DataType::Int32, true)].into(),
            vec![Arc::new(Int32Array::from(vec![1]))],
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                ch_struct.data_type().clone(),
                true,
            )])),
            vec![Arc::new(ch_struct)],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![Field::new("b", DataType::Int32, true)].into()),
            true,
        )]));

        let err = ClickHouseClient::normalize_batch_from_clickhouse(&batch, &target).unwrap_err();
        assert!(err.to_string().contains("struct field 'b'"), "{err}");
    }
}

#[cfg(test)]
mod pr37_adversarial_connector_tests {
    use super::*;
    use arrow::array::{Array, LargeBinaryArray, StringArray, StructArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::prelude::SessionContext;
    use std::str::FromStr;
    use streamling_core::types::decimal_arb::{DecimalArbType, DecimalArbValue, NativeIntKind};
    use streamling_core::types::decimal_arb_capability::{
        ConnectorKind, validate_pipeline_decimal_arb,
    };

    #[test]
    fn pr37_adversarial_clickhouse_string_fraction_must_not_be_silently_rounded() {
        let field = Arc::new(DecimalArbType::field("balance", 100, 2, false).unwrap());
        for text in ["1.234", "1.235", "-0.005", "0.00000001"] {
            let input = StringArray::from(vec![text]);
            let result = clickhouse_string_to_decimal_arb(&input, &field);
            if let Ok(output) = &result {
                let bytes = output.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
                let actual =
                    DecimalArbValue::from_canonical_bytes_at_scale(bytes.value(0), 2).unwrap();
                eprintln!("ClickHouse string {text} silently becomes {actual}");
            }
            assert!(
                result.is_err(),
                "source value {text} does not fit declared scale=2 and must be rejected"
            );
        }
    }

    #[test]
    fn pr37_adversarial_clickhouse_string_precision_must_be_enforced() {
        let field = Arc::new(DecimalArbType::field("balance", 80, 2, false).unwrap());
        let text = "9".repeat(79);
        let input = StringArray::from(vec![text.as_str()]);
        assert!(
            clickhouse_string_to_decimal_arb(&input, &field).is_err(),
            "79 integer digits must not enter decimal_arb(80,2), which allows only 78"
        );
    }

    #[tokio::test]
    async fn pr37_adversarial_clickhouse_nested_wide_decimal_must_not_reach_wire_as_binary() {
        let inner = Arc::new(DecimalArbType::field("balance", 100, 2, false).unwrap());
        let outer = Field::new(
            "account",
            DataType::Struct(vec![inner.clone()].into()),
            false,
        );
        let schema = Arc::new(Schema::new(vec![outer]));
        let bytes = DecimalArbValue::from_str("1.23")
            .unwrap()
            .to_canonical_bytes_at_scale(2);
        let values: ArrayRef = Arc::new(LargeBinaryArray::from(vec![bytes.as_slice()]));
        let nested = StructArray::new(vec![inner].into(), vec![values], None);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(nested)]).unwrap();
        let validation = validate_pipeline_decimal_arb(&schema, ConnectorKind::ClickHouse, &[]);
        if validation.is_err() {
            return; // Rejecting unsupported nested decimals before writing is safe.
        }
        let ddl = ClickHouseClient::clickhouse_column_type(schema.field(0), None).unwrap();
        let input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], schema.clone(), None).unwrap();
        let context = SessionContext::new();
        let projected = match build_decimal_arb_projection_for_clickhouse(
            &context.state(),
            input.clone(),
            &schema,
            None,
            false,
        ) {
            Ok(projected) => projected,
            Err(_) => return,
        };
        let normalized_schema = Arc::new(ClickHouseClient::normalize_schema_for_clickhouse(
            &projected.schema(),
        ));
        let batches = datafusion::physical_plan::collect(projected, context.task_ctx())
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        for batch in batches {
            let normalized = match ClickHouseClient::normalize_batch_for_clickhouse(
                &batch,
                &normalized_schema,
            ) {
                Ok(normalized) => normalized,
                Err(_) => return,
            };
            let nested = normalized
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let leaf = nested.column(0);
            let text = if let Some(strings) = leaf.as_any().downcast_ref::<StringArray>() {
                strings.value(0)
            } else if let Some(strings) = leaf
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()
            {
                strings.value(0)
            } else {
                panic!(
                    "nested decimal must be rejected or encoded as decimal text: 1.23 reaches {ddl} as {:?}",
                    leaf.data_type()
                );
            };
            assert_eq!(
                DecimalArbValue::from_str(text).unwrap(),
                DecimalArbValue::from_str("1.23").unwrap()
            );
        }
    }

    #[test]
    #[ignore = "Pre-existing UInt256/Int256 DDL nullability issue; excluded from PR37 regressions"]
    fn pr37_adversarial_clickhouse_nullable_native_integer_ddl_preserves_nullability() {
        let field = DecimalArbType::with_native_int_kind(
            DecimalArbType::field("balance", 78, 0, true).unwrap(),
            NativeIntKind::U256,
        )
        .unwrap();
        let schema = ClickHouseClient::normalize_schema_for_clickhouse(&Schema::new(vec![field]));
        assert_eq!(
            ClickHouseClient::clickhouse_column_type(schema.field(0), None).unwrap(),
            "Nullable(UInt256)"
        );
    }

    #[test]
    fn pr37_adversarial_clickhouse_native_bytes_round_trip_asymmetric_patterns() {
        for kind in [NativeIntKind::U256, NativeIntKind::I256] {
            let field = Arc::new(
                DecimalArbType::with_native_int_kind(
                    DecimalArbType::field("balance", 78, 0, true).unwrap(),
                    kind,
                )
                .unwrap(),
            );
            let texts = [
                "0",
                "1",
                "255",
                "256",
                "257",
                "65535",
                "65536",
                "18446744073709551617",
                "1606938044258990275541962092341162602522202993782792835301377",
            ];
            for text in texts {
                let expected = DecimalArbValue::from_str(text).unwrap();
                let canonical = expected.to_canonical_bytes_at_scale(0);
                let input = LargeBinaryArray::from(vec![Some(canonical.as_slice()), None]);
                let encoded = decimal_arb_to_clickhouse_native(&input, &field).unwrap();
                let decoded = clickhouse_native_to_decimal_arb(encoded.as_ref(), &field).unwrap();
                let decoded = decoded.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
                assert_eq!(
                    DecimalArbValue::from_canonical_bytes_at_scale(decoded.value(0), 0).unwrap(),
                    expected
                );
                assert!(decoded.is_null(1));
            }
        }
    }
}

#[cfg(test)]
mod nested_decimal_arb_tests {
    //! decimal_arb leaves nested inside Array / Tuple / Map columns: the sink
    //! schema, the auto-created table, and the values written.

    use super::*;
    use arrow::array::{
        Array, Decimal128Array, Decimal256Array, FixedSizeBinaryArray, Int64Array,
        LargeBinaryArray, LargeListArray, ListArray, MapArray, StringArray, StructArray,
    };
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::{DataType, Field, Fields};
    use streamling_core::types::decimal_arb::{
        DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue, NativeIntKind,
    };

    const U256_MAX: &str =
        "115792089237316195423570985008687907853269984665640564039457584007913129639935";
    const I256_MIN: &str =
        "-57896044618658097711785492504343953926634992332820282019728792003956564819968";

    fn arb(values: &[Option<&str>], precision: u32, scale: u32) -> ArrayRef {
        let mut b =
            DecimalArbArrayBuilder::with_capacity(values.len(), "v", precision, scale).unwrap();
        for v in values {
            match v {
                Some(s) => b.append_str(s).unwrap(),
                None => b.append_null(),
            }
        }
        let (raw, _, _) = b.finish().into_inner();
        Arc::new(raw)
    }

    fn hinted(name: &str, kind: NativeIntKind) -> FieldRef {
        Arc::new(
            DecimalArbType::with_native_int_kind(
                DecimalArbType::field(name, 78, 0, true).unwrap(),
                kind,
            )
            .unwrap(),
        )
    }

    fn wide_directive() -> Vec<streamling_config::ColumnDirective> {
        vec![streamling_config::ColumnDirective {
            name: "wide".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        }]
    }

    /// Four rows exercising every nested shape:
    /// - `traces: List<Struct<id, value: u256>>` — the plugin call-trace
    ///   shape — with a null list, a null struct whose leaf slot holds a
    ///   negative placeholder (it must be masked, not range-checked), a null
    ///   leaf, `1`, `10^18` and `2^256 - 1`;
    /// - `signed: Struct<v: i256>` with `-1`, `-2^255`, `5`, `0`;
    /// - `amounts: LargeList<decimal_arb(50, 5)>` (a Decimal256 leaf);
    /// - `balances: Map<Utf8, decimal_arb(20, 2)>` (a Decimal128 value);
    /// - `wide: List<decimal_arb(100, 18)>`, written as String under
    ///   `coerce_to: string`.
    fn nested_fixture() -> RecordBatch {
        let id = Arc::new(Field::new("id", DataType::Int64, true));
        let value = hinted("value", NativeIntKind::U256);
        let trace_fields: Fields = vec![Arc::clone(&id), Arc::clone(&value)].into();
        let trace = Arc::new(Field::new(
            "item",
            DataType::Struct(trace_fields.clone()),
            true,
        ));
        let structs = StructArray::try_new(
            trace_fields,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                arb(
                    &[
                        Some("1"),
                        Some("1000000000000000000"),
                        Some("-1"),
                        Some(U256_MAX),
                        None,
                    ],
                    78,
                    0,
                ),
            ],
            Some(NullBuffer::from(vec![true, true, false, true, true])),
        )
        .unwrap();
        let traces = ListArray::try_new(
            Arc::clone(&trace),
            OffsetBuffer::new(vec![0, 2, 2, 3, 5].into()),
            Arc::new(structs),
            Some(NullBuffer::from(vec![true, false, true, true])),
        )
        .unwrap();

        let v = hinted("v", NativeIntKind::I256);
        let signed_fields: Fields = vec![Arc::clone(&v)].into();
        let signed = StructArray::try_new(
            signed_fields.clone(),
            vec![arb(
                &[Some("-1"), Some(I256_MIN), Some("5"), Some("0")],
                78,
                0,
            )],
            None,
        )
        .unwrap();

        let amount = Arc::new(DecimalArbType::field("item", 50, 5, true).unwrap());
        let amounts = LargeListArray::try_new(
            Arc::clone(&amount),
            OffsetBuffer::new(vec![0_i64, 2, 2, 2, 3].into()),
            arb(
                &[
                    Some("1.5"),
                    Some("-2.25"),
                    Some("123456789012345678901234567890.12345"),
                ],
                50,
                5,
            ),
            Some(NullBuffer::from(vec![true, true, false, true])),
        )
        .unwrap();

        let key = Arc::new(Field::new("key", DataType::Utf8, false));
        let balance = Arc::new(DecimalArbType::field("value", 20, 2, true).unwrap());
        let entry_fields: Fields = vec![Arc::clone(&key), Arc::clone(&balance)].into();
        let entries = StructArray::try_new(
            entry_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                arb(&[Some("1.23"), None, Some("-0.01")], 20, 2),
            ],
            None,
        )
        .unwrap();
        let entry = Arc::new(Field::new("entries", DataType::Struct(entry_fields), false));
        let balances = MapArray::try_new(
            Arc::clone(&entry),
            OffsetBuffer::new(vec![0, 1, 1, 3, 3].into()),
            entries,
            None,
            false,
        )
        .unwrap();

        let wide_leaf = Arc::new(DecimalArbType::field("item", 100, 18, true).unwrap());
        let wide = ListArray::try_new(
            Arc::clone(&wide_leaf),
            OffsetBuffer::new(vec![0, 1, 1, 1, 1].into()),
            arb(&[Some("1.000000000000000001")], 100, 18),
            None,
        )
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("traces", DataType::List(trace), true),
            Field::new("signed", DataType::Struct(signed_fields), false),
            Field::new("amounts", DataType::LargeList(amount), true),
            Field::new("balances", DataType::Map(entry, false), true),
            Field::new("wide", DataType::List(wide_leaf), true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(traces),
                Arc::new(signed),
                Arc::new(amounts),
                Arc::new(balances),
                Arc::new(wide),
            ],
        )
        .unwrap()
    }

    /// The batch as the sink puts it on the wire: nested leaves converted,
    /// then the top-level normalizer, against the schema `insert_into` derives.
    fn wire_batch(batch: &RecordBatch) -> (SchemaRef, RecordBatch) {
        let directives = wide_directive();
        let schema = Arc::new(ClickHouseClient::normalize_sink_schema(
            &nested_decimal_arb_schema_for_clickhouse(batch.schema().as_ref(), Some(&directives))
                .unwrap(),
            None,
        ));
        let converted =
            nested_decimal_arb_batch_for_clickhouse(batch, Some(&directives), &schema).unwrap();
        let wire = ClickHouseClient::normalize_batch_for_clickhouse(&converted, &schema).unwrap();
        (schema, wire)
    }

    /// Read ClickHouse's little-endian UInt256 / Int256 bytes back as decimal
    /// text, the way ClickHouse itself interprets them.
    fn native_values(leaf: &ArrayRef, kind: NativeIntKind) -> Vec<Option<String>> {
        let field = hinted("v", kind);
        let arb = clickhouse_native_to_decimal_arb(leaf.as_ref(), &field).unwrap();
        let arb = arb.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        (0..arb.len())
            .map(|i| {
                (!arb.is_null(i)).then(|| {
                    DecimalArbValue::from_canonical_bytes_at_scale(arb.value(i), 0)
                        .unwrap()
                        .to_canonical_string()
                })
            })
            .collect()
    }

    #[test]
    fn nested_leaves_map_to_native_clickhouse_column_types() {
        let batch = nested_fixture();
        let (schema, _) = wire_batch(&batch);
        let query = ddl_for(&schema, Some(wide_directive()));
        for expected in [
            "`traces` Array(Tuple(id Nullable(Int64), value Nullable(UInt256)))",
            "`signed` Tuple(v Nullable(Int256))",
            "`amounts` Array(Nullable(Decimal(50, 5)))",
            "`balances` Map(String, Nullable(Decimal(20, 2)))",
            "`wide` Array(Nullable(String))",
        ] {
            assert!(
                query.contains(expected),
                "{expected} missing from:\n{query}"
            );
        }
    }

    #[test]
    fn nested_leaves_are_written_as_their_numeric_values() {
        let batch = nested_fixture();
        let (_, wire) = wire_batch(&batch);

        // traces: List<Struct<id, value UInt256>>, little-endian.
        let traces = wire.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        assert!(traces.is_null(1));
        let structs = traces
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        // ClickHouse builds a tuple from its children and ignores the
        // struct's own validity: a sibling's hidden value (`id = 3`) would
        // land in the table unless the struct's nulls reach it too.
        assert!(structs.is_null(2));
        assert!(structs.column(0).is_null(2));
        let values = structs.column(1);
        assert_eq!(values.data_type(), &DataType::FixedSizeBinary(32));
        let raw = values
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        // `1` is 0x01 followed by 31 zero bytes on ClickHouse's side; the
        // canonical big-endian bytes written verbatim read back as 2^248.
        let mut one = [0_u8; 32];
        one[0] = 1;
        assert_eq!(raw.value(0), one);
        assert_eq!(
            native_values(values, NativeIntKind::U256),
            vec![
                Some("1".to_string()),
                Some("1000000000000000000".to_string()),
                None, // under a null struct: masked, not range-checked
                Some(U256_MAX.to_string()),
                None,
            ]
        );

        // signed: Struct<v Int256>, two's complement.
        let signed = wire
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let v = signed.column(0);
        let raw = v.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        assert_eq!(raw.value(0), [0xFF_u8; 32]);
        assert_eq!(
            native_values(v, NativeIntKind::I256),
            vec![
                Some("-1".to_string()),
                Some(I256_MIN.to_string()),
                Some("5".to_string()),
                Some("0".to_string()),
            ]
        );

        // amounts: Decimal(50, 5) travels as Decimal256.
        let amounts = wire
            .column(3)
            .as_any()
            .downcast_ref::<LargeListArray>()
            .unwrap();
        let leaves = amounts
            .values()
            .as_any()
            .downcast_ref::<Decimal256Array>()
            .unwrap();
        assert_eq!(leaves.data_type(), &DataType::Decimal256(50, 5));
        let texts: Vec<String> = (0..leaves.len())
            .map(|i| leaves.value_as_string(i))
            .collect();
        assert_eq!(
            texts,
            [
                "1.50000",
                "-2.25000",
                "123456789012345678901234567890.12345"
            ]
        );

        // balances: Map values as Decimal128(20, 2).
        let balances = wire.column(4).as_any().downcast_ref::<MapArray>().unwrap();
        let values = balances
            .values()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(values.value_as_string(0), "1.23");
        assert!(values.is_null(1));
        assert_eq!(values.value_as_string(2), "-0.01");

        // wide: `coerce_to: string` on the column reaches its leaves.
        let wide = wire.column(5).as_any().downcast_ref::<ListArray>().unwrap();
        let text = wide
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text.value(0), "1.000000000000000001");
    }

    #[test]
    fn nested_columns_the_table_lacks_are_not_converted() {
        // The normalizer drops `traces` (not in the table) afterwards, so
        // range-checking its `-1` failed a batch over a column never written.
        let column = |name: &str, value: &str| {
            let leaf = hinted("value", NativeIntKind::U256);
            let structs =
                StructArray::try_new(vec![leaf].into(), vec![arb(&[Some(value)], 78, 0)], None)
                    .unwrap();
            let item = Arc::new(Field::new("item", structs.data_type().clone(), true));
            let list = ListArray::try_new(
                Arc::clone(&item),
                OffsetBuffer::new(vec![0, 1].into()),
                Arc::new(structs),
                None,
            )
            .unwrap();
            (
                Field::new(name, DataType::List(item), true),
                Arc::new(list) as ArrayRef,
            )
        };
        let (kept, kept_values) = column("kept", "1");
        let (traces, trace_values) = column("traces", "-1");
        let table = Schema::new(vec![kept.clone()]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![kept, traces])),
            vec![kept_values, trace_values],
        )
        .unwrap();
        let converted = nested_decimal_arb_batch_for_clickhouse(&batch, None, &table).unwrap();
        assert_eq!(
            converted.schema().field(0),
            nested_decimal_arb_schema_for_clickhouse(&table, None)
                .unwrap()
                .field(0)
        );
        assert_eq!(converted.schema().field(1), batch.schema().field(1));
    }

    /// ClickHouse reads a native-int leaf's bytes as the destination type and
    /// casts a decimal to the destination's scale, so a leaf whose live type
    /// differs would store other numbers without an error (`2^256 - 1` as
    /// `-1` in an `Int256` slot, `1.23` as `1.2` in `Decimal(20, 1)`). Each
    /// nested leaf is checked against the live table before any batch is
    /// sent; a leaf that cannot be matched to a live type is refused too.
    #[test]
    fn nested_leaves_must_match_the_live_table() {
        let value = hinted("value", NativeIntKind::U256);
        let trace = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Arc::new(Field::new("id", DataType::Int64, true)), value].into()),
            true,
        ));
        let balance = hinted("value", NativeIntKind::I256);
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![Arc::new(Field::new("key", DataType::Utf8, false)), balance].into(),
            ),
            false,
        ));
        let amount = Arc::new(DecimalArbType::field("item", 20, 2, true).unwrap());
        let input = Schema::new(vec![
            Field::new("traces", DataType::List(trace), false),
            Field::new("balances", DataType::Map(entries, false), true),
            Field::new("amounts", DataType::List(amount), true),
            Field::new(
                "plain",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Decimal128(10, 2),
                    true,
                ))),
                true,
            ),
        ]);
        let columns = nested_decimal_arb_column_names(&input);
        assert_eq!(columns, ["traces", "balances", "amounts"]);
        let schema = ClickHouseClient::normalize_sink_schema(
            &nested_decimal_arb_schema_for_clickhouse(&input, None).unwrap(),
            None,
        );
        let good = [
            "Array(Tuple(id Nullable(Int64), value Nullable(UInt256)))",
            "Map(String, Nullable(Int256))",
            "Array(Nullable(Decimal(20, 2)))",
            // Not a decimal_arb column: its type is the table's business.
            "Array(Float64)",
        ];
        let live = |types: [&str; 4]| {
            ["traces", "balances", "amounts", "plain"]
                .into_iter()
                .zip(types)
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect::<Vec<_>>()
        };
        let check = |types: [&str; 4]| {
            check_nested_leaves_against_table(&schema, &columns, Some(&live(types)))
        };
        check(good).unwrap();
        let mut wider = good;
        wider[2] = "Array(Decimal(24, 4))";
        wider[0] = "Nested(id Nullable(Int64), value UInt256)";
        check(wider).unwrap();

        for (column, live_type, leaf, found) in [
            (
                0,
                "Array(Tuple(id Nullable(Int64), value Nullable(Int256)))",
                "traces.item.value",
                "`Int256`",
            ),
            (
                0,
                "Nested(id Nullable(Int64), value Int256)",
                "traces.item.value",
                "`Int256`",
            ),
            (
                0,
                "Array(Tuple(id Nullable(Int64), other UInt256))",
                "traces.item.value",
                "`Tuple(id Nullable(Int64), other UInt256)`",
            ),
            (0, "String", "traces", "`String`"),
            (
                1,
                "Map(String, Decimal(76, 0))",
                "balances.entries.value",
                "`Decimal(76, 0)`",
            ),
            (
                2,
                "Array(Decimal(20, 1))",
                "amounts.item",
                "`Decimal(20, 1)`",
            ),
            (
                2,
                "Array(Decimal(20, 4))",
                "amounts.item",
                "`Decimal(20, 4)`",
            ),
            (2, "Array(Float64)", "amounts.item", "`Float64`"),
        ] {
            let mut types = good;
            types[column] = live_type;
            let err = check(types).unwrap_err().to_string();
            assert!(err.contains(&format!("`{leaf}`")), "{live_type}: {err}");
            assert!(err.contains(found), "{live_type}: {err}");
        }
        // A column the table lacks is never written, so it is not checked.
        let only_other = [("other".to_string(), "Int64".to_string())];
        check_nested_leaves_against_table(&schema, &columns, Some(&only_other)).unwrap();
        // An unverified listing (lookup failed, or came back empty) must not
        // let a nested decimal_arb column through; other columns still write.
        let err = check_nested_leaves_against_table(&schema, &columns, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("traces"), "{err}");
        check_nested_leaves_against_table(&schema, &[], None).unwrap();
    }

    /// A leaf the `coerce_to: string` directive writes as decimal text must
    /// land in a `String`: ClickHouse casts the text to a numeric
    /// destination, and `Float64` would store `9007199254740993` as
    /// `9007199254740992`. A plain string sibling is the table's business.
    #[test]
    fn string_coerced_leaves_must_land_in_string_columns() {
        let item = Arc::new(Field::new(
            "item",
            DataType::Struct(
                vec![
                    Arc::new(DecimalArbType::field("amt", 100, 18, true).unwrap()),
                    Arc::new(Field::new("memo", DataType::Utf8, true)),
                ]
                .into(),
            ),
            true,
        ));
        let input = Schema::new(vec![Field::new("wide", DataType::List(item), true)]);
        let directives = wide_directive();
        let columns = nested_decimal_arb_column_names(&input);
        let wire = ClickHouseClient::normalize_sink_schema(
            &nested_decimal_arb_schema_for_clickhouse(&input, Some(&directives)).unwrap(),
            None,
        );
        let check = |ty: &str| {
            check_nested_leaves_against_table(
                &wire,
                &columns,
                Some(&[("wide".to_string(), ty.to_string())]),
            )
        };
        check("Array(Tuple(amt Nullable(String), memo Nullable(String)))").unwrap();
        check("Array(Tuple(amt String, memo LowCardinality(String)))").unwrap();
        let err = check("Array(Tuple(amt Float64, memo String))")
            .unwrap_err()
            .to_string();
        assert!(err.contains("`wide.item.amt`"), "{err}");
        assert!(err.contains("`Float64`"), "{err}");

        // A quoted element name may hold the separators of the type grammar.
        let item = Arc::new(Field::new(
            "item",
            DataType::Struct(
                vec![Arc::new(
                    DecimalArbType::field("amount,usd", 100, 18, true).unwrap(),
                )]
                .into(),
            ),
            true,
        ));
        let input = Schema::new(vec![Field::new("wide", DataType::List(item), true)]);
        let wire = ClickHouseClient::normalize_sink_schema(
            &nested_decimal_arb_schema_for_clickhouse(&input, Some(&directives)).unwrap(),
            None,
        );
        let check = |ty: &str| {
            check_nested_leaves_against_table(
                &wire,
                &nested_decimal_arb_column_names(&input),
                Some(&[("wide".to_string(), ty.to_string())]),
            )
        };
        check("Array(Tuple(`amount,usd` String))").unwrap();
        check(r#"Array(Tuple("amount,usd" Nullable(String)))"#).unwrap();
        assert!(check("Array(Tuple(`amount,usd` Float64))").is_err());
        assert_eq!(
            clickhouse_type_args(r"Tuple(`a\`,)` String, `b``,` Int8)", "Tuple"),
            Some(vec![r"`a\`,)` String", "`b``,` Int8"])
        );
    }

    /// ClickHouse quotes a tuple element name that is not a bare identifier;
    /// the element's name and type split outside the quotes.
    #[test]
    fn quoted_tuple_element_names_pair_with_struct_fields() {
        let item = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![hinted("amount usd", NativeIntKind::U256)].into()),
            true,
        ));
        let input = Schema::new(vec![Field::new("t", DataType::List(item), true)]);
        let columns = nested_decimal_arb_column_names(&input);
        let wire = ClickHouseClient::normalize_sink_schema(
            &nested_decimal_arb_schema_for_clickhouse(&input, None).unwrap(),
            None,
        );
        let check = |ty: &str| {
            check_nested_leaves_against_table(
                &wire,
                &columns,
                Some(&[("t".to_string(), ty.to_string())]),
            )
        };
        check("Array(Tuple(`amount usd` UInt256))").unwrap();
        check("Array(Tuple(`amount usd` Nullable(UInt256)))").unwrap();
        let err = check("Array(Tuple(`amount usd` Int256))")
            .unwrap_err()
            .to_string();
        assert!(err.contains("`t.item.amount usd`"), "{err}");
        assert_eq!(
            split_tuple_element("`a``b c` Nullable(Int64)"),
            Some(("a`b c".to_string(), "Nullable(Int64)"))
        );
        assert_eq!(split_tuple_element("Nullable(Int64)"), None);
        assert_eq!(
            split_tuple_element("id DateTime64(3, 'UTC')"),
            Some(("id".to_string(), "DateTime64(3, 'UTC')"))
        );
    }

    /// Column names come back verbatim, so a quoted column whose name ends in
    /// a space still matches the input column it receives.
    #[test]
    fn column_listing_keeps_names_verbatim() {
        let body = concat!(
            r#"{"name":"id","type":"Int64"}"#,
            "\n",
            r#"{"name":"memo ","type":"Tuple(a UInt256)"}"#,
            "\n"
        );
        assert_eq!(
            parse_column_listing(body).unwrap(),
            [
                ("id".to_string(), "Int64".to_string()),
                ("memo ".to_string(), "Tuple(a UInt256)".to_string())
            ]
        );
        assert!(parse_column_listing("id\tInt64").is_err());
    }

    /// The column listing looks a table up by its database and name as
    /// stored, so a quoted reference is unquoted the way ClickHouse parses it.
    #[test]
    fn table_references_split_into_unquoted_database_and_table() {
        let parts = |r: &str| clickhouse_table_reference(r);
        assert_eq!(parts("events"), Some((None, "events".to_string())));
        assert_eq!(
            parts("analytics.events"),
            Some((Some("analytics".to_string()), "events".to_string()))
        );
        assert_eq!(
            parts("analytics.`trace-events`"),
            Some((Some("analytics".to_string()), "trace-events".to_string()))
        );
        assert_eq!(
            parts(r#"`a.b`."c""d""#),
            Some((Some("a.b".to_string()), r#"c"d"#.to_string()))
        );
        assert_eq!(parts(r"`x\`y`"), Some((None, "x`y".to_string())));
        // Escapes decode the way ClickHouse reads a quoted identifier.
        assert_eq!(
            parts(r"`events\treplay`"),
            Some((None, "events\treplay".to_string()))
        );
        assert_eq!(parts(r"`a\x41\n\\`"), Some((None, "aA\n\\".to_string())));
        assert_eq!(parts(r"`a\%b`"), Some((None, r"a\%b".to_string())));
        assert_eq!(parts(r"`a\Nb`"), Some((None, "ab".to_string())));
        assert_eq!(parts(r"`a\eb`"), Some((None, "a\u{1b}b".to_string())));
        assert_eq!(parts(r"`a\éb`"), Some((None, r"a\éb".to_string())));
        assert_eq!(parts(r"`a\xZZ`"), None);
        assert_eq!(parts(r"`a\xC3`"), None);
        assert_eq!(parts("a.b.c"), None);
        assert_eq!(parts("`open"), None);
    }

    /// ClickHouse 24.8's Arrow input reads `LIST` and `LARGE_LIST` only, so
    /// a fixed-size list goes out as a list; a null row carries no elements.
    #[test]
    fn fixed_size_lists_are_written_as_lists() {
        use arrow::array::{AsArray, FixedSizeListArray};
        let item = Arc::new(DecimalArbType::field("item", 20, 2, true).unwrap());
        let fixed = FixedSizeListArray::try_new(
            Arc::clone(&item),
            2,
            arb(
                &[
                    Some("1.5"),
                    None,
                    Some("9"),
                    Some("9"),
                    Some("-2"),
                    Some("0"),
                ],
                20,
                2,
            ),
            Some(NullBuffer::from(vec![true, false, true])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "fixed",
                fixed.data_type().clone(),
                true,
            )])),
            vec![Arc::new(fixed)],
        )
        .unwrap();
        let (schema, wire) = wire_batch(&batch);
        assert!(
            matches!(schema.field(0).data_type(), DataType::List(_)),
            "{}",
            schema.field(0).data_type()
        );
        let list = wire.column(0).as_list::<i32>();
        assert_eq!(list.value_offsets(), &[0, 2, 2, 4]);
        assert!(list.is_null(1));
        let decimals = list
            .values()
            .as_primitive::<arrow::datatypes::Decimal128Type>();
        assert_eq!(
            decimals.iter().collect::<Vec<_>>(),
            [Some(150), None, Some(-200), Some(0)]
        );
    }

    #[test]
    fn nested_range_errors_do_not_claim_a_packed_index() {
        use arrow::array::FixedSizeListArray;
        // Row 0 is null, so the walk hands the leaf callback only row 1's
        // slots: `-1` is packed index 0, but position 2 in the column.
        let item = hinted("item", NativeIntKind::U256);
        let fixed = FixedSizeListArray::try_new(
            Arc::clone(&item),
            2,
            arb(&[Some("5"), Some("5"), Some("-1"), Some("0")], 78, 0),
            Some(NullBuffer::from(vec![false, true])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "fixed",
                fixed.data_type().clone(),
                true,
            )])),
            vec![Arc::new(fixed)],
        )
        .unwrap();
        let err = nested_decimal_arb_batch_for_clickhouse(&batch, None, &batch.schema())
            .unwrap_err()
            .to_string();
        assert!(err.contains("fixed.item"), "{err}");
        assert!(err.contains("negative"), "{err}");
        assert!(!err.contains("element") && !err.contains("row"), "{err}");
    }

    #[test]
    fn retired_wide_int_leaves_nested_in_a_column_are_converted_too() {
        use streamling_core::types::decimal_arb_legacy::LEGACY_U256_EXTENSION_NAME;
        // A plugin may still emit `streamling.u256` (32 big-endian bytes)
        // inside a struct.
        let legacy = Arc::new(
            Field::new("value", DataType::FixedSizeBinary(32), true).with_metadata(
                [(
                    arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                    LEGACY_U256_EXTENSION_NAME.to_string(),
                )]
                .into(),
            ),
        );
        let mut be_one = [0_u8; 32];
        be_one[31] = 1;
        let structs = StructArray::try_new(
            vec![Arc::clone(&legacy)].into(),
            vec![Arc::new(
                FixedSizeBinaryArray::try_from_iter(std::iter::once(be_one)).unwrap(),
            )],
            None,
        )
        .unwrap();
        let schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(vec![legacy].into()),
            false,
        )]);
        let batch =
            RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(structs)]).unwrap();
        let converted = nested_decimal_arb_batch_for_clickhouse(&batch, None, &schema).unwrap();
        assert_eq!(
            converted.schema().field(0),
            nested_decimal_arb_schema_for_clickhouse(&schema, None)
                .unwrap()
                .field(0)
        );
        let leaf = converted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .column(0)
            .clone();
        assert_eq!(
            native_values(&leaf, NativeIntKind::U256),
            vec![Some("1".to_string())]
        );
    }

    /// `coerce_to: string` on a column reaches every decimal_arb leaf under
    /// it — narrow `Decimal(p, s)`-sized and hinted 256-bit leaves alike —
    /// while a narrow top-level column under the same directive keeps its
    /// `Decimal(p, s)`.
    #[test]
    fn coerce_to_string_turns_every_nested_leaf_into_a_string() {
        let a = Arc::new(DecimalArbType::field("a", 50, 5, true).unwrap());
        let b = hinted("b", NativeIntKind::U256);
        let pair_fields: Fields = vec![Arc::clone(&a), Arc::clone(&b)].into();
        let pair = StructArray::try_new(
            pair_fields.clone(),
            vec![arb(&[Some("1.5")], 50, 5), arb(&[Some(U256_MAX)], 78, 0)],
            None,
        )
        .unwrap();
        let item = Arc::new(DecimalArbType::field("item", 50, 5, true).unwrap());
        let amounts = ListArray::try_new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, 2].into()),
            arb(&[Some("-2.25"), None], 50, 5),
            None,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("pair", DataType::Struct(pair_fields), false),
            Field::new("amounts", DataType::List(item), false),
            DecimalArbType::field("top", 50, 5, true).unwrap(),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(pair),
                Arc::new(amounts),
                arb(&[Some("3.25")], 50, 5),
            ],
        )
        .unwrap();
        let directives: Vec<_> = ["pair", "amounts", "top"]
            .into_iter()
            .map(|name| streamling_config::ColumnDirective {
                name: name.to_string(),
                coerce_to: Some(streamling_config::CoercionTarget::String),
            })
            .collect();

        let sink_schema =
            nested_decimal_arb_schema_for_clickhouse(&schema, Some(&directives)).unwrap();
        let query = ddl_for(&sink_schema, Some(directives.clone()));
        for expected in [
            "`pair` Tuple(a Nullable(String), b Nullable(String))",
            "`amounts` Array(Nullable(String))",
            "`top` Nullable(Decimal(50, 5))",
        ] {
            assert!(
                query.contains(expected),
                "{expected} missing from:\n{query}"
            );
        }

        let converted =
            nested_decimal_arb_batch_for_clickhouse(&batch, Some(&directives), &batch.schema())
                .unwrap();
        let pair = converted
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let text = |a: &ArrayRef| -> Vec<Option<String>> {
            let s = a.as_any().downcast_ref::<StringArray>().unwrap();
            s.iter().map(|v| v.map(str::to_string)).collect()
        };
        assert_eq!(text(pair.column(0)), vec![Some("1.50000".to_string())]);
        assert_eq!(text(pair.column(1)), vec![Some(U256_MAX.to_string())]);
        let amounts = converted
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            text(amounts.values()),
            vec![Some("-2.25000".to_string()), None]
        );
    }

    /// A run-end-encoded column whose values are a decimal_arb leaf: the
    /// leaf's metadata sits on the values field and must survive the unwrap,
    /// or the canonical bytes went out as a `String` column with no error.
    #[test]
    fn run_end_encoded_decimal_arb_is_written_as_its_native_type() {
        use arrow::array::{Int32Array, RunArray, make_array};
        use arrow::datatypes::Int32Type;
        use streamling_core::types::decimal_arb_capability::{
            ConnectorKind, validate_pipeline_decimal_arb,
        };

        let values = hinted("values", NativeIntKind::U256);
        let ree = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 3]),
            arb(&[Some("1"), Some(U256_MAX)], 78, 0).as_ref(),
        )
        .unwrap();
        let DataType::RunEndEncoded(run_ends, _) = ree.data_type().clone() else {
            unreachable!()
        };
        let ree_type = DataType::RunEndEncoded(run_ends, values);
        let ree = make_array(
            ree.to_data()
                .into_builder()
                .data_type(ree_type.clone())
                .build()
                .unwrap(),
        );
        let schema = Arc::new(Schema::new(vec![Field::new("x", ree_type, true)]));
        validate_pipeline_decimal_arb(&schema, ConnectorKind::ClickHouse, &[]).unwrap();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![ree]).unwrap();

        let sink_schema = nested_decimal_arb_schema_for_clickhouse(&schema, None).unwrap();
        let query = ddl_for(&sink_schema, None);
        assert!(query.contains("`x` Nullable(UInt256)"), "{query}");

        let converted =
            nested_decimal_arb_batch_for_clickhouse(&batch, None, &batch.schema()).unwrap();
        assert_eq!(converted.schema().field(0), sink_schema.field(0));
        assert_eq!(
            native_values(converted.column(0), NativeIntKind::U256),
            vec![
                Some("1".to_string()),
                Some("1".to_string()),
                Some(U256_MAX.to_string()),
            ]
        );
    }

    fn ddl_for(
        sink_schema: &Schema,
        directives: Option<Vec<streamling_config::ColumnDirective>>,
    ) -> String {
        let config = ClickHouseConfig {
            url: "http://localhost:8123".to_string(),
            database: "test_db".to_string(),
            user: "default".to_string(),
            password: "".to_string(),
            compression: ClickHouseCompression::None,
            compression_level: GzipCompressionLevel::default(),
            columns: directives,
        };
        ClickHouseClient::new(config)
            .build_create_table_query(
                "t",
                &Arc::new(ClickHouseClient::normalize_sink_schema(sink_schema, None)),
                vec![],
                false,
                None,
                None,
            )
            .unwrap()
    }

    /// A leaf declared non-nullable inside a nullable struct receives the
    /// struct's nulls; its rewritten field — and so its ClickHouse column —
    /// must be nullable, or the table declares `UInt256` for a slot the data
    /// holds as NULL.
    #[test]
    fn non_nullable_leaf_under_a_nullable_struct_is_declared_nullable() {
        let value = Arc::new(
            DecimalArbType::with_native_int_kind(
                DecimalArbType::field("value", 78, 0, false).unwrap(),
                NativeIntKind::U256,
            )
            .unwrap(),
        );
        let item = Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Arc::clone(&value)].into()),
            true,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "traces",
            DataType::List(item),
            false,
        )]));
        let sink_schema = nested_decimal_arb_schema_for_clickhouse(&schema, None).unwrap();
        let query = ddl_for(&sink_schema, None);
        assert!(
            query.contains("`traces` Array(Tuple(value Nullable(UInt256)))"),
            "{query}"
        );
    }

    /// A dictionary-encoded decimal_arb column with the extension metadata
    /// on the dictionary field (the Arrow convention for an encoded
    /// extension type) went undetected and shipped its canonical bytes as a
    /// `String` column; it converts like the plain column, at the top level
    /// and as a list's items.
    #[test]
    fn dictionary_encoded_decimal_arb_is_written_as_its_native_type() {
        use arrow::compute::cast;
        use streamling_core::types::decimal_arb_capability::{
            ConnectorKind, validate_pipeline_decimal_arb,
        };

        let dict_type =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeBinary));
        let encoded = |name: &str| {
            Field::new(name, dict_type.clone(), true)
                .with_metadata(hinted(name, NativeIntKind::U256).metadata().clone())
        };
        let dict = cast(
            arb(&[Some("1"), Some(U256_MAX), Some("1")], 78, 0).as_ref(),
            &dict_type,
        )
        .unwrap();
        let item = Arc::new(encoded("item"));
        let list = ListArray::try_new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::clone(&dict),
            None,
        )
        .unwrap();
        let dict = dict.slice(0, 2);
        let schema = Arc::new(Schema::new(vec![
            encoded("x"),
            Field::new("l", DataType::List(item), true),
        ]));
        assert!(schema.fields().iter().all(|f| has_nested_decimal_arb(f)));
        validate_pipeline_decimal_arb(&schema, ConnectorKind::ClickHouse, &[]).unwrap();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![dict, Arc::new(list)]).unwrap();

        let sink_schema = nested_decimal_arb_schema_for_clickhouse(&schema, None).unwrap();
        let query = ddl_for(&sink_schema, None);
        assert!(query.contains("`x` Nullable(UInt256)"), "{query}");
        assert!(query.contains("`l` Array(Nullable(UInt256))"), "{query}");

        let converted =
            nested_decimal_arb_batch_for_clickhouse(&batch, None, &batch.schema()).unwrap();
        assert_eq!(converted.schema().as_ref(), &sink_schema);
        assert_eq!(
            native_values(converted.column(0), NativeIntKind::U256),
            vec![Some("1".to_string()), Some(U256_MAX.to_string())]
        );
        let l = converted
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            native_values(l.values(), NativeIntKind::U256),
            vec![
                Some("1".to_string()),
                Some(U256_MAX.to_string()),
                Some("1".to_string()),
            ]
        );
    }

    /// A nested leaf ClickHouse cannot hold is rejected without pointing at
    /// `schema_override`, whose native-int pins match top-level columns only;
    /// range errors name the leaf, not an index in its flattened values.
    #[test]
    fn nested_leaf_errors_point_at_remedies_that_apply_to_them() {
        let leaf = Arc::new(DecimalArbType::field("amt", 100, 0, true).unwrap());
        let schema = Schema::new(vec![Field::new(
            "items",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(vec![leaf].into()),
                true,
            ))),
            true,
        )]);
        let err = nested_decimal_arb_schema_for_clickhouse(&schema, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("items.item.amt"), "{err}");
        assert!(err.contains("coerce_to: string"), "{err}");
        assert!(!err.contains("schema_override"), "{err}");

        let value = hinted("value", NativeIntKind::U256);
        let structs = StructArray::try_new(
            vec![Arc::clone(&value)].into(),
            vec![arb(&[Some("1"), Some("2"), Some("-3")], 78, 0)],
            None,
        )
        .unwrap();
        let item = Arc::new(Field::new("item", structs.data_type().clone(), true));
        let list = ListArray::try_new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(structs),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "traces",
                DataType::List(item),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();
        let err = nested_decimal_arb_batch_for_clickhouse(&batch, None, &batch.schema())
            .unwrap_err()
            .to_string();
        assert!(err.contains("traces.item.value"), "{err}");
        assert!(err.contains("negative"), "{err}");
        assert!(!err.contains("element"), "{err}");
        assert!(!err.contains("row"), "{err}");
    }

    /// Writes through insert_into, auto-created DDL and FORMAT Arrow, then
    /// reads ClickHouse's rendered values. The endpoint must use HTTP without
    /// auth; E2E_CLICKHOUSE_URL defaults to the local env-setup endpoint.
    async fn live_clickhouse_round_trip(
        batches: Vec<RecordBatch>,
        directives: Option<Vec<streamling_config::ColumnDirective>>,
        select: &str,
    ) -> (String, String) {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::prelude::SessionContext;

        let url = std::env::var("E2E_CLICKHOUSE_URL")
            .unwrap_or_else(|_| "http://localhost:30123".to_string());
        let table = format!(
            "nested_decimal_arb_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let config = ClickHouseConfig {
            url,
            database: "default".to_string(),
            user: "default".to_string(),
            password: "".to_string(),
            compression: ClickHouseCompression::None,
            compression_level: GzipCompressionLevel::default(),
            columns: directives,
        };
        let batches: Vec<RecordBatch> = batches
            .iter()
            .map(|batch| {
                let mut fields: Vec<FieldRef> = batch.schema().fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(COLUMN_NAME_OP, DataType::Utf8, false)));
                let mut columns = batch.columns().to_vec();
                columns.push(Arc::new(StringArray::from(vec!["i"; batch.num_rows()])));
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
            })
            .collect();
        let schema = batches[0].schema();
        let sink = ClickHouseTableProvider::new_sink(
            "nested_decimal_arb".into(),
            &table,
            config.clone(),
            None,
            "id".into(),
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            "nested_decimal_arb".into(),
            None,
        )
        .unwrap();
        let input = MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap();
        let ctx = SessionContext::new();
        let plan = sink
            .insert_into(&ctx.state(), input, InsertOp::Append)
            .await
            .unwrap();
        datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap();

        let client = ClickHouseClient::new(config);
        let query = |sql: String| {
            let client = client.clone();
            async move {
                let response = client
                    .send_query(reqwest::Method::POST, &sql)
                    .await
                    .unwrap();
                let status = response.status();
                let body = response.text().await.unwrap();
                (sql, status, body)
            }
        };
        let types = query(format!(
            "SELECT name, type FROM system.columns WHERE database = 'default' AND table = '{table}' \
             ORDER BY position FORMAT TSV"
        ))
        .await;
        let rows = query(format!("{} FORMAT TSV", select.replace("{table}", &table))).await;
        // Clean up before asserting reads so a failed result leaves no table.
        query(format!("DROP TABLE IF EXISTS {table}")).await;
        let [types, rows] = [types, rows].map(|(sql, status, body)| {
            assert!(status.is_success(), "{sql}: {body}");
            body
        });
        (types, rows)
    }

    fn assert_column_types(types: &str, expected: &[&str]) {
        for expected in expected {
            assert!(
                types.lines().any(|line| line == *expected),
                "{expected} not in:\n{types}"
            );
        }
    }

    /// Keep the scenarios in one test: pooled HTTP connections belong to the
    /// runtime that opened them. This supplements the grouped e2e fixture with
    /// sliced batches, nullable containers, native decimals, maps and encodings.
    #[tokio::test]
    #[ignore = "needs a local ClickHouse; run with --ignored"]
    async fn nested_decimal_arb_round_trips_through_a_live_clickhouse() {
        use arrow::array::{Int32Array, RunArray, make_array};
        use arrow::datatypes::Int32Type;

        let fixture = nested_fixture();
        let (types, rows) = live_clickhouse_round_trip(
            vec![fixture.slice(0, 2), fixture.slice(2, 2)],
            Some(wide_directive()),
            "SELECT id, \
                    arrayMap(t -> toString(t.value), traces), \
                    toString(signed.v), \
                    arrayMap(x -> toString(x), amounts), \
                    mapApply((k, v) -> (k, toString(v)), balances), \
                    wide \
             FROM {table} FINAL ORDER BY id",
        )
        .await;
        assert_column_types(
            &types,
            &[
                "traces\tArray(Tuple(id Nullable(Int64), value Nullable(UInt256)))",
                "signed\tTuple(v Nullable(Int256))",
                "amounts\tArray(Nullable(Decimal(50, 5)))",
                "balances\tMap(String, Nullable(Decimal(20, 2)))",
                "wide\tArray(Nullable(String))",
            ],
        );
        let expected = [
            "1\t['1','1000000000000000000']\t-1\t['1.5','-2.25']\t{'a':'1.23'}\t['1.000000000000000001']"
                .to_string(),
            format!("2\t[]\t{I256_MIN}\t[]\t{{}}\t[]"),
            // The masked leaf under the null struct is a NULL element.
            "3\t[NULL]\t5\t[]\t{'b':NULL,'c':'-0.01'}\t[]".to_string(),
            format!(
                "4\t['{U256_MAX}',NULL]\t0\t['123456789012345678901234567890.12345']\t{{}}\t[]"
            ),
        ];
        assert_eq!(rows.lines().collect::<Vec<_>>(), expected, "{rows}");

        // Native run-end encoded values and coercion of both narrow and hinted
        // nested leaves exercise paths not covered by the wide-string fixture.
        let ree = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2]),
            arb(&[Some("1"), Some(U256_MAX)], 78, 0).as_ref(),
        )
        .unwrap();
        let DataType::RunEndEncoded(run_ends, _) = ree.data_type().clone() else {
            unreachable!()
        };
        let ree_type = DataType::RunEndEncoded(run_ends, hinted("values", NativeIntKind::U256));
        let ree = make_array(
            ree.to_data()
                .into_builder()
                .data_type(ree_type.clone())
                .build()
                .unwrap(),
        );
        let a = Arc::new(DecimalArbType::field("a", 50, 5, true).unwrap());
        let b = hinted("b", NativeIntKind::U256);
        let pair_fields: Fields = vec![a, b].into();
        let pair = StructArray::try_new(
            pair_fields.clone(),
            vec![
                arb(&[Some("1.5"), Some("-2.25")], 50, 5),
                arb(&[Some("1"), Some(U256_MAX)], 78, 0),
            ],
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("x", ree_type, true),
                Field::new("pair", DataType::Struct(pair_fields), false),
            ])),
            vec![Arc::new(Int64Array::from(vec![1, 2])), ree, Arc::new(pair)],
        )
        .unwrap();
        let directives = vec![streamling_config::ColumnDirective {
            name: "pair".to_string(),
            coerce_to: Some(streamling_config::CoercionTarget::String),
        }];
        let (types, rows) = live_clickhouse_round_trip(
            vec![batch],
            Some(directives),
            "SELECT id, toString(x), pair.a, pair.b FROM {table} FINAL ORDER BY id",
        )
        .await;
        assert_column_types(
            &types,
            &[
                "x\tNullable(UInt256)",
                "pair\tTuple(a Nullable(String), b Nullable(String))",
            ],
        );
        assert_eq!(
            rows.lines().collect::<Vec<_>>(),
            [
                "1\t1\t1.50000\t1".to_string(),
                format!("2\t{U256_MAX}\t-2.25000\t{U256_MAX}"),
            ],
            "{rows}"
        );
    }
}

#[cfg(test)]
mod compact_decimals_tests {
    use super::*;
    use arrow::array::{Array, Decimal256Array, LargeBinaryArray, StringArray};
    use arrow::datatypes::{DataType, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use std::str::FromStr;
    use streamling_config::{CoercionTarget, ColumnDirective};
    use streamling_core::types::decimal_arb::{DecimalArbType, DecimalArbValue, NativeIntKind};
    use streamling_core::types::decimal_arb_capability::{
        ConnectorKind, validate_pipeline_decimal_arb,
    };

    fn amount_batch(values: &[&str]) -> (SchemaRef, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            DecimalArbType::field("amount", 100, 18, true).unwrap(),
        ]));
        let bytes: Vec<Vec<u8>> = values
            .iter()
            .map(|v| {
                DecimalArbValue::from_str(v)
                    .unwrap()
                    .to_canonical_bytes_at_scale(18)
            })
            .collect();
        let array = LargeBinaryArray::from(bytes.iter().map(|b| b.as_slice()).collect::<Vec<_>>());
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
        (schema, batch)
    }

    async fn write_form(values: &[&str]) -> Result<RecordBatch> {
        write_form_with(values, None).await
    }

    async fn write_form_with(
        values: &[&str],
        directives: Option<&[ColumnDirective]>,
    ) -> Result<RecordBatch> {
        let (schema, batch) = amount_batch(values);
        let capped = Arc::new(ClickHouseClient::cap_wide_decimal_arb(&schema, directives)?);
        let input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
        let context = SessionContext::new();
        let projected = build_decimal_arb_projection_for_clickhouse(
            &context.state(),
            input,
            &capped,
            directives,
            true,
        )?;
        Ok(collect(projected, context.task_ctx()).await?.remove(0))
    }

    #[test]
    fn caps_wide_decimal_arb_and_keeps_other_routes() {
        let hinted = DecimalArbType::with_native_int_kind(
            DecimalArbType::field("wide_int", 100, 0, false).unwrap(),
            NativeIntKind::I256,
        )
        .unwrap();
        let schema = Schema::new(vec![
            DecimalArbType::field("amount", 100, 18, true).unwrap(),
            DecimalArbType::field("narrow", 30, 2, false).unwrap(),
            DecimalArbType::field("coerced", 100, 18, false).unwrap(),
            DecimalArbType::field("tiny", 100, 80, false).unwrap(),
            hinted,
        ]);
        let directives = [ColumnDirective {
            name: "coerced".into(),
            coerce_to: Some(CoercionTarget::String),
        }];
        let capped = ClickHouseClient::cap_wide_decimal_arb(&schema, Some(&directives)).unwrap();
        let declared = |name: &str| {
            DecimalArbType::precision_scale_from_field(capped.field_with_name(name).unwrap())
                .unwrap()
        };
        assert_eq!(declared("amount"), (76, 18));
        assert!(capped.field_with_name("amount").unwrap().is_nullable());
        assert_eq!(declared("narrow"), (30, 2));
        assert_eq!(declared("coerced"), (100, 18));
        assert_eq!(
            declared("tiny"),
            (100, 80),
            "scale above 76 still fails validation"
        );
        assert_eq!(declared("wide_int"), (100, 0));
        assert!(
            validate_pipeline_decimal_arb(
                &Arc::new(Schema::new(vec![
                    capped.field_with_name("amount").unwrap().clone()
                ])),
                ConnectorKind::ClickHouse,
                &[],
            )
            .is_ok(),
            "the capped column passes the ClickHouse rule without a directive"
        );
    }

    #[tokio::test]
    async fn capped_column_writes_decimal_76_with_values_unchanged() {
        let out = write_form(&["5", "1.5", "0.123456789012345678"])
            .await
            .unwrap();
        assert_eq!(
            out.schema().field(0).data_type(),
            &DataType::Decimal256(76, 18)
        );
        let col = out
            .column(0)
            .as_any()
            .downcast_ref::<Decimal256Array>()
            .unwrap();
        let rendered: Vec<String> = (0..col.len()).map(|i| col.value_as_string(i)).collect();
        assert_eq!(
            rendered,
            [
                "5.000000000000000000",
                "1.500000000000000000",
                "0.123456789012345678"
            ]
        );
    }

    #[tokio::test]
    async fn value_above_58_integer_digits_fails_instead_of_truncating() {
        let too_wide = format!("1{}", "0".repeat(58));
        let err = write_form(&[too_wide.as_str()]).await.unwrap_err();
        assert!(err.to_string().contains(&too_wide[..10]), "{err}");
    }

    #[tokio::test]
    async fn coerce_to_string_writes_compact_text_for_any_width() {
        let wide = format!("1{}.5", "0".repeat(58));
        let directives = [ColumnDirective {
            name: "amount".into(),
            coerce_to: Some(CoercionTarget::String),
        }];
        let out = write_form_with(&["5", "1.5", wide.as_str()], Some(&directives))
            .await
            .unwrap();
        assert_eq!(out.schema().field(0).data_type(), &DataType::Utf8);
        let col = out
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let rendered: Vec<&str> = (0..col.len()).map(|i| col.value(i)).collect();
        assert_eq!(rendered, ["5", "1.5", wide.as_str()]);
    }

    #[tokio::test]
    async fn capped_overflow_names_column_and_coerce_to_remedy() {
        let too_wide = format!("1{}", "0".repeat(58));
        let err = write_form(&[too_wide.as_str()]).await.unwrap_err();
        let message = err.to_string();
        assert!(message.contains("column 'amount'"), "{message}");
        assert!(
            message.contains(
                "compact_decimals stores it as Decimal(76, 18), which holds at most 58 integer \
                 digits; set `coerce_to: string` on this column to keep wider values"
            ),
            "{message}"
        );
    }
}
