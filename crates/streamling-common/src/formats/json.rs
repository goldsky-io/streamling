use crate::data::COLUMN_NAME_OP;
use crate::formats::decimal_arb_text::{
    decimal_arb_leaves_as_text_field, decimal_arb_leaves_from_text, decimal_arb_leaves_to_text,
    field_contains_decimal_arb,
};
use crate::formats::{FromArrowConverter, ToArrowConverter};
use crate::types::decimal_arb_legacy::{
    downgrade_legacy_wide_ints, field_contains_legacy_wide_int, upgrade_legacy_wide_int_batch,
    upgrade_legacy_wide_int_field,
};
// U256/I256 are retired — wide integers flow through decimal_arb only.
use crate::types::decimal_arb::{DecimalArbArray, DecimalArbType};
use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    Decimal128Type, Decimal256Type, Float32Type, Float64Type, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, i256,
};
use arrow::temporal_conversions::{as_datetime, as_time};
use arrow_json::reader::Decoder;
use arrow_json::writer::{Encoder, EncoderFactory, EncoderOptions, JsonFormat, NullableEncoder};
use arrow_json::{ReaderBuilder, WriterBuilder};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bigdecimal::BigDecimal;
use bigdecimal::num_bigint::{BigInt, Sign};
use chrono::{NaiveDateTime, NaiveTime, Timelike};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use num_traits::Zero;
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tracing::{error, warn};

use crate::streamling_user_err;

#[derive(Debug, Default)]
// Formats json without any characters separating items
pub struct NoDelimiter {}
impl JsonFormat for NoDelimiter {}

pub struct FromArrowToJsonConverter {
    compact_decimals: bool,
    mirror: bool,
}

impl FromArrowToJsonConverter {
    pub fn new() -> Self {
        Self {
            compact_decimals: false,
            mirror: false,
        }
    }

    /// The row form a Mirror (Flink) sink wrote, for pipelines migrated from
    /// Mirror: no `_gs_op` field, decimals as JSON numbers in their shortest
    /// form, binary as base64, and Flink's text for timestamps, times and
    /// floats that are not numbers.
    pub fn mirror() -> Self {
        Self {
            compact_decimals: false,
            mirror: true,
        }
    }

    /// Render `decimal_arb` values without fractional trailing zeros (the
    /// `compact_decimals` sink option). Values stay JSON strings.
    pub fn with_compact_decimals(mut self, compact: bool) -> Self {
        self.compact_decimals = compact;
        self
    }

    fn to_json(&self, batch: &RecordBatch) -> Result<Vec<u8>> {
        // A plugin source may still hand over the retired FixedSizeBinary(32)
        // `streamling.u256` / `streamling.i256` columns; as decimal_arb they
        // print their value below, where the raw bytes printed as hex.
        let upgraded = upgrade_legacy_wide_int_batch(batch).map_err(DataFusionError::from)?;
        let batch = upgraded.as_ref().unwrap_or(batch);

        if self.mirror {
            return mirror_row_json(batch);
        }

        // If the schema carries any decimal_arb extension field — at the top
        // level OR nested inside a Struct / List / Map — rewrite those leaves to
        // Utf8 (canonical decimal text) so the standard arrow-json writer emits
        // the value, not the raw canonical bytes as hex. (Top-level-only handling
        // was the cause of F6: nested decimal_arb serialized as hex.)
        let needs_transform = batch
            .schema()
            .fields()
            .iter()
            .any(|f| field_contains_decimal_arb(f));

        let transformed_batch = if needs_transform {
            let mut new_fields: Vec<Field> = Vec::with_capacity(batch.num_columns());
            let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
            for (idx, field) in batch.schema().fields().iter().enumerate() {
                let (nf, na) =
                    decimal_arb_leaves_to_text(field, batch.column(idx), self.compact_decimals)?;
                new_fields.push(nf);
                new_columns.push(na);
            }
            let new_schema = Arc::new(Schema::new(new_fields));
            RecordBatch::try_new(new_schema, new_columns)?
        } else {
            batch.clone()
        };

        let buf = Vec::new();
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<Vec<u8>, NoDelimiter>(buf);
        writer.write(&transformed_batch)?;
        writer.finish()?;
        let buf = writer.into_inner();

        Ok(buf)
    }
}

fn mirror_row_json(batch: &RecordBatch) -> Result<Vec<u8>> {
    let schema = batch.schema();
    let data_columns: Vec<usize> = (0..batch.num_columns())
        .filter(|&i| schema.field(i).name() != COLUMN_NAME_OP)
        .collect();
    let batch = batch.project(&data_columns)?;
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(MirrorEncoderFactory))
        .build::<Vec<u8>, NoDelimiter>(Vec::new());
    writer.write(&batch)?;
    writer.finish()?;
    Ok(writer.into_inner())
}

/// Replaces the arrow-json encoders whose output differs from Flink's
/// `JsonRowSerializationSchema`. Every other type keeps the default encoder.
#[derive(Debug)]
struct MirrorEncoderFactory;

impl EncoderFactory for MirrorEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> std::result::Result<Option<NullableEncoder<'a>>, ArrowError> {
        fn base64_json<'b>(values: impl Iterator<Item = Option<&'b [u8]>>) -> Vec<String> {
            values
                .map(|v| format!("\"{}\"", BASE64.encode(v.unwrap_or_default())))
                .collect()
        }
        let field = value_field(field, array.data_type()).unwrap_or(field);
        // One token per row of a primitive array; `$render` gives `None` for
        // a value the type cannot show.
        macro_rules! primitives {
            ($t:ty, $render:expr) => {{
                let values = array.as_primitive::<$t>();
                (0..values.len())
                    .map(|i| {
                        if values.is_null(i) {
                            return Ok(String::new());
                        }
                        let value = values.value(i);
                        $render(value).ok_or_else(|| {
                            ArrowError::JsonError(format!(
                                "field '{}': cannot write {value:?} as JSON",
                                field.name()
                            ))
                        })
                    })
                    .collect::<std::result::Result<Vec<String>, ArrowError>>()?
            }};
        }
        macro_rules! timestamps {
            ($t:ty, $zoned:expr) => {
                primitives!($t, |v| as_datetime::<$t>(v)
                    .map(|datetime| mirror_timestamp(datetime, $zoned)))
            };
        }
        macro_rules! times {
            ($t:ty) => {
                primitives!($t, |v| as_time::<$t>(i64::from(v)).map(mirror_time))
            };
        }
        let tokens = match array.data_type() {
            DataType::LargeBinary if DecimalArbType::is_decimal_arb_field(field) => {
                let decimals = DecimalArbArray::try_from_array_and_field(
                    array.as_binary::<i64>().clone(),
                    field,
                )
                .map_err(|e| ArrowError::JsonError(e.to_string()))?;
                (0..decimals.len())
                    .map(|i| {
                        decimals.value(i).map(|v| {
                            v.map(|v| mirror_decimal(v.as_bigdecimal()))
                                .unwrap_or_default()
                        })
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| ArrowError::JsonError(e.to_string()))?
            }
            DataType::Decimal128(_, scale) => primitives!(Decimal128Type, |v: i128| Some(
                mirror_decimal(&BigDecimal::new(BigInt::from(v), i64::from(*scale)))
            )),
            DataType::Decimal256(_, scale) => primitives!(Decimal256Type, |v: i256| {
                let unscaled = BigInt::from_signed_bytes_le(&v.to_le_bytes());
                Some(mirror_decimal(&BigDecimal::new(
                    unscaled,
                    i64::from(*scale),
                )))
            }),
            DataType::Binary => base64_json(array.as_binary::<i32>().iter()),
            DataType::LargeBinary => base64_json(array.as_binary::<i64>().iter()),
            DataType::BinaryView => base64_json(array.as_binary_view().iter()),
            DataType::FixedSizeBinary(_) => base64_json(array.as_fixed_size_binary().iter()),
            DataType::Timestamp(unit, tz) => {
                let zoned = tz.is_some();
                match unit {
                    TimeUnit::Second => timestamps!(TimestampSecondType, zoned),
                    TimeUnit::Millisecond => timestamps!(TimestampMillisecondType, zoned),
                    TimeUnit::Microsecond => timestamps!(TimestampMicrosecondType, zoned),
                    TimeUnit::Nanosecond => timestamps!(TimestampNanosecondType, zoned),
                }
            }
            DataType::Time32(TimeUnit::Second) => times!(Time32SecondType),
            DataType::Time32(_) => times!(Time32MillisecondType),
            DataType::Time64(TimeUnit::Microsecond) => times!(Time64MicrosecondType),
            DataType::Time64(_) => times!(Time64NanosecondType),
            DataType::Float32 => primitives!(Float32Type, |v: f32| mirror_float(
                f64::from(v),
                serde_json::to_string(&v)
            )),
            DataType::Float64 => primitives!(Float64Type, |v: f64| mirror_float(
                v,
                serde_json::to_string(&v)
            )),
            _ => return Ok(None),
        };
        Ok(Some(NullableEncoder::new(
            Box::new(JsonTokens(tokens)),
            array.nulls().cloned(),
        )))
    }
}

/// arrow-json hands the encoder of a list's or a map's values the field of
/// the list or map itself. This finds the field that describes the values.
fn value_field<'a>(field: &'a FieldRef, values: &DataType) -> Option<&'a FieldRef> {
    if field.data_type() == values {
        return Some(field);
    }
    match field.data_type() {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => value_field(item, values),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(key_value) => key_value
                .iter()
                .rev()
                .find_map(|entry| value_field(entry, values)),
            _ => None,
        },
        _ => None,
    }
}

/// One finished JSON token per row. The tokens are built up front because
/// `Encoder::encode` cannot report a value that fails to decode.
struct JsonTokens(Vec<String>);

impl Encoder for JsonTokens {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0[idx].as_bytes());
    }
}

/// Mirror (Jackson) dropped the trailing zeros of a decimal and wrote Java's
/// `BigDecimal.toString`: `5.000` as `5`, `1000` as `1E+3`, `0.0000001` as
/// `1E-7`. A JSON parser that keeps integers apart from floats sees the
/// difference.
fn mirror_decimal(value: &BigDecimal) -> String {
    if value.is_zero() {
        return "0".to_string();
    }
    let (unscaled, scale) = value.normalized().into_bigint_and_exponent();
    let sign = if unscaled.sign() == Sign::Minus {
        "-"
    } else {
        ""
    };
    let digits = unscaled.magnitude().to_string();
    let length = digits.len() as i64;
    let exponent = length - 1 - scale;
    if scale == 0 {
        format!("{sign}{digits}")
    } else if scale > 0 && exponent >= -6 {
        if length > scale {
            let (whole, fraction) = digits.split_at((length - scale) as usize);
            format!("{sign}{whole}.{fraction}")
        } else {
            let zeros = "0".repeat((scale - length) as usize);
            format!("{sign}0.{zeros}{digits}")
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let point = if rest.is_empty() { "" } else { "." };
        format!("{sign}{first}{point}{rest}E{exponent:+}")
    }
}

/// The fraction of a second, cut after the last non-zero digit and then
/// padded to a multiple of `group` digits. Empty for a whole second.
fn second_fraction(nanos: u32, group: usize) -> String {
    let text = format!("{nanos:09}");
    let digits = text.trim_end_matches('0').len().div_ceil(group) * group;
    if digits == 0 {
        String::new()
    } else {
        format!(".{}", &text[..digits])
    }
}

/// Mirror wrote a Flink `TIMESTAMP` as local date and time with the shortest
/// fraction (`2024-01-02T03:04:05.12`), and a `TIMESTAMP_LTZ` as
/// `Instant.toString` (`2024-01-02T03:04:05.120Z`).
fn mirror_timestamp(datetime: NaiveDateTime, zoned: bool) -> String {
    let seconds = datetime.format("%Y-%m-%dT%H:%M:%S");
    if zoned {
        format!(
            "\"{seconds}{}Z\"",
            second_fraction(datetime.nanosecond(), 3)
        )
    } else {
        format!("\"{seconds}{}\"", second_fraction(datetime.nanosecond(), 1))
    }
}

fn mirror_time(time: NaiveTime) -> String {
    let fraction = second_fraction(time.nanosecond(), 1);
    format!("\"{}{fraction}\"", time.format("%H:%M:%S"))
}

/// Mirror (Jackson) wrote a float that is not a number as a string.
/// `number` is the JSON text of a finite `value`.
fn mirror_float(value: f64, number: serde_json::Result<String>) -> Option<String> {
    if value.is_nan() {
        Some("\"NaN\"".to_string())
    } else if value.is_infinite() {
        let sign = if value < 0.0 { "-" } else { "" };
        Some(format!("\"{sign}Infinity\""))
    } else {
        number.ok()
    }
}

impl Default for FromArrowToJsonConverter {
    fn default() -> Self {
        Self::new()
    }
}

impl FromArrowConverter<Vec<u8>> for FromArrowToJsonConverter {
    fn convert_from_batch(&self, batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
        if batch.num_rows() == 0 {
            return Ok(vec![]);
        }

        let mut buffer = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let row = batch.slice(i, 1);
            buffer.push(self.to_json(&row)?);
        }

        Ok(buffer)
    }
}

pub struct JsonToArrowConverter {
    schema: SchemaRef,
    values: Vec<String>,
    decoder: Decoder,
    single_row_mode: bool,
    field_to_extract: Option<String>,
}

impl JsonToArrowConverter {
    /// Create a new JSON to Arrow converter
    /// `single_row_mode` - if true, each JSON string represents a single row, otherwise a JSON array of objects is expected
    /// `field_to_extract` - if set, the field to extract from the JSON object. This allows to "unwrap" a JSON object, e.g. an envelope
    pub fn new(schema: SchemaRef, single_row_mode: bool, field_to_extract: Option<String>) -> Self {
        // Every existing caller passes a schema already known to be decodable (a schema this
        // same converter round-trips through `FromArrowToJsonConverter`, or one built from a
        // fixed set of Arrow types); an unsupported type here is a bug in the caller, not user
        // input, so this panics instead of returning an error. Callers that build the schema
        // from user input (a script transform's `schema:` YAML, an upstream source schema)
        // must use `try_new`.
        Self::try_new(schema, single_row_mode, field_to_extract, false)
            .expect("schema is decodable: not user-supplied here, see fn doc")
    }

    /// Fallible variant of [`Self::new`] for schemas built from user input: reports a schema
    /// type arrow_json can't decode as an error naming the offending field(s) instead of
    /// panicking.
    ///
    /// `coerce_primitive` casts a value of the wrong JS-originating JSON kind into the declared
    /// column type instead of raising an error (a string into a number column, a float into an
    /// int column, a number into a string column).
    pub fn try_new(
        schema: SchemaRef,
        single_row_mode: bool,
        field_to_extract: Option<String>,
        coerce_primitive: bool,
    ) -> Result<Self> {
        let decoder = Self::build_decoder(&schema, coerce_primitive)?;
        Ok(Self {
            schema,
            values: Vec::new(),
            decoder,
            single_row_mode,
            field_to_extract,
        })
    }

    /// Builds the decoder for `schema`.
    ///
    /// decimal_arb leaves decode as Utf8 and convert back afterwards in
    /// `convert_batch_to_original_schema`. The rewrite is recursive: a decimal_arb nested in a
    /// struct/list/map needs it just as much as a top-level one.
    ///
    /// A retired `streamling.u256` / `streamling.i256` leaf needs the same treatment. The
    /// writer upgrades those columns to decimal_arb text on the way out
    /// (`upgrade_legacy_wide_int_batch`), so a script hands back decimal text; left declared as
    /// `FixedSizeBinary(32)` here, arrow-json reads that text as HEX — 32 wrong bytes for an
    /// all-hex 64-character number, and a hard error for any other width.
    ///
    /// Errors when `schema` declares a type arrow_json can't decode (e.g. an Interval type):
    /// callers that build the schema from user input (a script transform's `schema:` YAML) must
    /// report that as a user error, not panic.
    fn build_decoder(schema: &SchemaRef, coerce_primitive: bool) -> Result<Decoder> {
        let needs_transform = schema.fields().iter().any(|f| decodes_as_other_type(f));

        let decoder_schema = if needs_transform {
            let new_fields = schema
                .fields()
                .iter()
                .map(|f| {
                    // arrow_json has no Dictionary decoder: decode the value type and cast
                    // back in `convert_batch_to_original_schema`.
                    // ponytail: top-level dictionaries only; a nested one still errors.
                    if let DataType::Dictionary(_, value) = f.data_type() {
                        return Ok(f.as_ref().clone().with_data_type(value.as_ref().clone()));
                    }
                    // Legacy leaves become their decimal_arb equivalent first, so the text
                    // rewrite reaches them too.
                    let upgraded =
                        upgrade_legacy_wide_int_field(f).map_err(DataFusionError::from)?;
                    Ok(decimal_arb_leaves_as_text_field(
                        upgraded.as_ref().unwrap_or(f),
                    ))
                })
                .collect::<Result<Vec<Field>>>()?;
            Arc::new(Schema::new(new_fields))
        } else {
            schema.clone()
        };

        ReaderBuilder::new(decoder_schema.clone())
            .with_coerce_primitive(coerce_primitive)
            .build_decoder()
            .map_err(|e| {
                // arrow_json names the offending type but not the field. Probe each field on
                // its own so the error names the field(s) the user must change.
                let offending: Vec<&str> = decoder_schema
                    .fields()
                    .iter()
                    .filter(|f| {
                        ReaderBuilder::new(Arc::new(Schema::new(vec![f.as_ref().clone()])))
                            .build_decoder()
                            .is_err()
                    })
                    .map(|f| f.name().as_str())
                    .collect();
                let fields_named = if offending.is_empty() {
                    String::new()
                } else {
                    format!(" (offending fields: {})", offending.join(", "))
                };
                DataFusionError::from(streamling_user_err!(
                    "unsupported type in script transform schema{fields_named}: {}",
                    e
                ))
            })
    }

    /// Decodes newline-delimited JSON (one JSON object per line) into a single `RecordBatch`
    /// against this converter's schema. Used to decode WASM script transform output, where the
    /// JS runtime writes one JSON object per output row.
    ///
    /// A declared column missing from a row decodes as null. Empty input returns an empty batch.
    pub fn decode_ndjson(&mut self, bytes: &[u8]) -> Result<RecordBatch> {
        if bytes.is_empty() {
            return Ok(RecordBatch::new_empty(self.schema.clone()));
        }

        // A key the script returns that the output schema doesn't declare is dropped by
        // arrow_json. Warn once per process so schema drift (renamed or derived columns)
        // shows up instead of silently null downstream. Every row is scanned, so a key
        // returned only by some rows is still caught.
        // ponytail: the scan stops after DRIFT_SCAN_ROWS rows process-wide so healthy
        // pipelines stop paying for the extra parse; drift first appearing later goes unwarned.
        const DRIFT_SCAN_ROWS: usize = 10_000;
        static ROWS_LEFT_TO_SCAN: AtomicUsize = AtomicUsize::new(DRIFT_SCAN_ROWS);
        let rows_left = ROWS_LEFT_TO_SCAN.load(Ordering::Relaxed);
        if rows_left > 0 {
            let (unknown, scanned) = unknown_output_keys(&self.schema, bytes, rows_left);
            if unknown.is_empty() {
                let _ =
                    ROWS_LEFT_TO_SCAN.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                        Some(left.saturating_sub(scanned))
                    });
            } else {
                warn!(
                    "script transform output contains keys not in the output schema \
                     (they are dropped): {:?}",
                    unknown
                );
                ROWS_LEFT_TO_SCAN.store(0, Ordering::Relaxed);
            }
        }

        let map_decode_err = |e: arrow_schema::ArrowError| {
            DataFusionError::from(streamling_user_err!(
                "script transform output does not match the output schema: {}",
                e
            ))
        };

        let mut batches = Vec::new();
        let mut offset = 0;
        while offset < bytes.len() {
            let read = self
                .decoder
                .decode(&bytes[offset..])
                .map_err(map_decode_err)?;
            offset += read;
            if let Some(batch) = self.decoder.flush().map_err(map_decode_err)? {
                batches.push(batch);
            }
            if read == 0 {
                // The decoder made no progress with bytes still on the input. Trailing
                // whitespace is fine (nothing left to decode); anything else is a malformed
                // tail that would otherwise be dropped silently.
                if bytes[offset..].iter().all(|b| b.is_ascii_whitespace()) {
                    break;
                }
                return Err(DataFusionError::from(streamling_user_err!(
                    "script transform output does not match the output schema: \
                     could not decode JSON starting at byte offset {offset}"
                )));
            }
        }
        if let Some(batch) = self.decoder.flush().map_err(map_decode_err)? {
            batches.push(batch);
        }

        let batch = if batches.is_empty() {
            RecordBatch::new_empty(self.schema.clone())
        } else {
            let decoder_schema = batches[0].schema();
            concat_batches(&decoder_schema, &batches)?
        };

        self.convert_batch_to_original_schema(batch)
    }

    fn extract_field_from(field: String, value: &Value) -> Result<Value> {
        match value.get(field.as_str()) {
            Some(v) => Ok(v.clone()),
            None => Err(streamling_user_err!("field '{}' not found in JSON object", field).into()),
        }
    }

    /// Convert a decoded batch back to the original schema: the Utf8 leaves
    /// the decoder produced become decimal_arb again, and a leaf the original
    /// schema declares as a retired `streamling.u256` / `streamling.i256`
    /// goes one step further, back to its `FixedSizeBinary(32)` wire shape
    /// through the value-checked bridge (which rejects a value the wire type
    /// cannot hold rather than truncating it). A dictionary column, decoded as
    /// its value type, is cast back to the dictionary.
    fn convert_batch_to_original_schema(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let needs_transform = self
            .schema
            .fields()
            .iter()
            .any(|f| decodes_as_other_type(f));

        if !needs_transform {
            return Ok(batch);
        }

        let mut new_columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
        for (idx, field) in self.schema.fields().iter().enumerate() {
            let upgraded = upgrade_legacy_wide_int_field(field).map_err(DataFusionError::from)?;
            let target = upgraded.as_ref().unwrap_or(field);
            let arr = decimal_arb_leaves_from_text(target, batch.column(idx))?;
            let arr =
                match downgrade_legacy_wide_ints(field, &arr).map_err(DataFusionError::from)? {
                    Some(downgraded) => downgraded,
                    None => arr,
                };
            let arr = if arr.data_type() == field.data_type() {
                arr
            } else {
                cast(&arr, field.data_type())?
            };
            new_columns.push(arr);
        }

        RecordBatch::try_new(self.schema.clone(), new_columns)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
    }
}

/// Whether `field` decodes from JSON through a different Arrow type than it declares
/// (decimal_arb and legacy wide ints as text, a dictionary as its value type).
fn decodes_as_other_type(field: &Field) -> bool {
    field_contains_decimal_arb(field)
        || field_contains_legacy_wide_int(field)
        || matches!(field.data_type(), DataType::Dictionary(..))
}

/// Keys in the first `max_rows` NDJSON rows of `bytes` that `schema` does not declare, and
/// the number of rows scanned. `_gs_op` is runtime plumbing (`collectResults` always emits
/// it) and is never reported.
fn unknown_output_keys(
    schema: &Schema,
    bytes: &[u8],
    max_rows: usize,
) -> (BTreeSet<String>, usize) {
    let mut unknown = BTreeSet::new();
    let mut scanned = 0;
    for line in bytes.split(|&b| b == b'\n').take(max_rows) {
        scanned += 1;
        if let Ok(Value::Object(obj)) = serde_json::from_slice(line) {
            unknown.extend(
                obj.into_iter()
                    .map(|(k, _)| k)
                    .filter(|k| k != COLUMN_NAME_OP && schema.field_with_name(k).is_err()),
            );
        }
    }
    (unknown, scanned)
}

impl ToArrowConverter<String> for JsonToArrowConverter {
    fn buffer(&mut self, value: String) {
        self.values.push(value);
    }

    fn convert_to_batch(&mut self) -> Result<RecordBatch> {
        if self.values.is_empty() {
            return Ok(RecordBatch::new_empty(self.schema.clone()));
        }

        if self.single_row_mode {
            for value in &self.values {
                let row: Value = serde_json::from_str(value.as_str()).map_err(|e| {
                    let json_preview = if value.len() > 500 {
                        format!(
                            "{}... (truncated, total length: {})",
                            &value[..500],
                            value.len()
                        )
                    } else {
                        value.clone()
                    };
                    error!(
                        "Failed to parse JSON in single_row_mode: {}. JSON content: {}",
                        e, json_preview
                    );
                    DataFusionError::from(streamling_user_err!(
                        "failed to parse JSON in single-row mode: {}",
                        e
                    ))
                })?;
                let row = match &self.field_to_extract {
                    Some(field) => Self::extract_field_from(field.clone(), &row)?,
                    None => row,
                };
                let rows = vec![row];
                self.decoder.serialize(&rows)?;
            }
        } else {
            for value in &self.values {
                let rows: Vec<Value> = serde_json::from_str(value.as_str()).map_err(|e| {
                    let json_preview = if value.len() > 500 {
                        format!(
                            "{}... (truncated, total length: {})",
                            &value[..500],
                            value.len()
                        )
                    } else {
                        value.clone()
                    };
                    error!(
                        "Failed to parse JSON in batch mode: {}. JSON content: {}",
                        e, json_preview
                    );
                    DataFusionError::from(streamling_user_err!(
                        "failed to parse JSON in batch mode: {}",
                        e
                    ))
                })?;
                let rows = match &self.field_to_extract {
                    Some(field) => rows
                        .iter()
                        .map(|row| Self::extract_field_from(field.clone(), row))
                        .collect::<Result<Vec<Value>>>()?,
                    None => rows,
                };
                self.decoder.serialize(&rows)?;
            }
        }

        match self.decoder.flush() {
            Ok(Some(batch)) => {
                self.values.clear();
                // Convert the batch back to the original schema if U256/I256 fields were transformed
                self.convert_batch_to_original_schema(batch)
            }
            Ok(None) => {
                self.values.clear();
                Ok(RecordBatch::new_empty(self.schema.clone()))
            }
            Err(e) => Err(DataFusionError::ArrowError(Box::new(e), None)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue};
    use arrow_schema::{DataType, Fields};
    use datafusion::arrow::array::*;
    use datafusion::arrow::record_batch::RecordBatch;
    use std::str::FromStr;
    use std::sync::Arc;

    /// Test schema with two fields: `a` (Int32, non-nullable) and
    /// `b` (Utf8, nullable). Used by the basic JSON converter tests.
    fn create_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ]))
    }

    /// Round-trip a RecordBatch through `FromArrowToJsonConverter` →
    /// `JsonToArrowConverter` (batch mode) and assert the resulting
    /// batch equals the original. Used by the basic converter tests.
    fn assert_from_json_to_arrow_conversion(input: RecordBatch) {
        let schema = input.schema();
        // FromArrow → JSON
        let from_arrow = FromArrowToJsonConverter::new();
        let json_rows: Vec<Vec<u8>> = from_arrow.convert_from_batch(&input).unwrap();
        // Combine the per-row JSON objects into a JSON array string for batch-mode parse.
        let json_array = format!(
            "[{}]",
            json_rows
                .iter()
                .map(|row| std::str::from_utf8(row).unwrap().to_string())
                .collect::<Vec<_>>()
                .join(","),
        );
        let mut to_arrow = JsonToArrowConverter::new(schema, false, None);
        to_arrow.buffer(json_array);
        let output = to_arrow.convert_to_batch().unwrap();
        assert_eq!(output.num_rows(), input.num_rows());
        assert_eq!(output.num_columns(), input.num_columns());
    }

    #[test]
    fn test_from_arrow_to_json_converter() {
        let schema = create_test_schema();

        let a = Int32Array::from(vec![Some(1), Some(2), Some(3)]);
        let b = StringArray::from(vec![Some("foo"), None, Some("bar")]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(a) as ArrayRef, Arc::new(b) as ArrayRef],
        )
        .unwrap();

        let converter = FromArrowToJsonConverter::new();
        let rows = converter.convert_from_batch(&batch).unwrap();

        assert_eq!(rows.len(), 3);

        let expected = vec![
            r#"{"a":1,"b":"foo"}"#.as_bytes().to_vec(),
            r#"{"a":2,"b":null}"#.as_bytes().to_vec(),
            r#"{"a":3,"b":"bar"}"#.as_bytes().to_vec(),
        ];

        assert_eq!(rows, expected);
    }

    #[test]
    fn test_json_to_arrow_converter_batch() {
        let schema = create_test_schema();

        let mut converter = JsonToArrowConverter::new(schema.clone(), false, None);

        converter.buffer(
            r#"[{"a":1,"b":"foo"},
        {"a":2,"b":null},
        {"a":3,"b":"bar"}]"#
                .to_string(),
        );

        let batch = converter.convert_to_batch().unwrap();

        assert_from_json_to_arrow_conversion(batch);
    }

    #[test]
    fn test_json_to_arrow_converter_single_row() {
        let schema = create_test_schema();

        let mut converter = JsonToArrowConverter::new(schema.clone(), true, None);

        converter.buffer(r#"{"a":1,"b":"foo"}"#.to_string());
        converter.buffer(r#"{"a":2,"b":null}"#.to_string());
        converter.buffer(r#"{"a":3,"b":"bar"}"#.to_string());

        let batch = converter.convert_to_batch().unwrap();

        assert_from_json_to_arrow_conversion(batch);
    }

    /// A schema covering only a subset of the JSON object's fields decodes just those
    /// columns and ignores the rest. The Kafka JSON source relies on this to apply column
    /// projection by decoding against a projected payload schema.
    #[test]
    fn test_json_to_arrow_converter_subset_schema_ignores_extra_fields() {
        let subset_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        let mut converter = JsonToArrowConverter::new(subset_schema, true, None);
        converter.buffer(r#"{"a":1,"b":"foo"}"#.to_string());
        converter.buffer(r#"{"a":2,"b":"bar"}"#.to_string());

        let batch = converter.convert_to_batch().unwrap();

        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.num_rows(), 2);
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(a, &Int32Array::from(vec![1, 2]));
    }

    #[test]
    fn test_json_to_arrow_converter_batch_with_envelope() {
        let schema = create_test_schema();

        let mut converter =
            JsonToArrowConverter::new(schema.clone(), false, Some("data".to_string()));

        converter.buffer(
            r#"[{"metadata":{"op":"i"},"data":{"a":1,"b":"foo"}},
        {"metadata":{"op":"i"},"data":{"a":2,"b":null}},
        {"metadata":{"op":"i"},"data":{"a":3,"b":"bar"}}]"#
                .to_string(),
        );

        let batch = converter.convert_to_batch().unwrap();

        assert_from_json_to_arrow_conversion(batch);
    }

    #[test]
    fn test_json_to_arrow_converter_single_row_with_envelope() {
        let schema = create_test_schema();

        let mut converter =
            JsonToArrowConverter::new(schema.clone(), true, Some("data".to_string()));

        converter.buffer(r#"{"metadata":{"op":"i"},"data":{"a":1,"b":"foo"}}"#.to_string());
        converter.buffer(r#"{"metadata":{"op":"i"},"data":{"a":2,"b":null}}"#.to_string());
        converter.buffer(r#"{"metadata":{"op":"i"},"data":{"a":3,"b":"bar"}}"#.to_string());

        let batch = converter.convert_to_batch().unwrap();

        assert_from_json_to_arrow_conversion(batch);
    }

    // ------- decimal_arb JSON round-trip -------

    #[test]
    fn test_from_arrow_to_json_with_decimal_arb() {
        // Build a schema with a single decimal_arb(100, 18) field.
        let field = DecimalArbType::field("amount", 100, 18, true).unwrap();
        let schema = Arc::new(Schema::new(vec![field]));

        // Build a one-row batch with a 100-digit value.
        let mut s = String::with_capacity(101);
        s.push('1');
        for _ in 0..81 {
            s.push('0');
        }
        s.push('.');
        s.push_str("000000000000000001");

        let mut b = DecimalArbArrayBuilder::with_capacity(1, "amount", 100, 18).unwrap();
        b.append_str(&s).unwrap();
        let (raw, _, _) = b.finish().into_inner();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(raw) as ArrayRef]).unwrap();

        let converter = FromArrowToJsonConverter::new();
        let rows = converter.convert_from_batch(&batch).unwrap();
        assert_eq!(rows.len(), 1);
        let json_str = String::from_utf8(rows[0].clone()).unwrap();
        assert_eq!(json_str, format!(r#"{{"amount":"{}"}}"#, s));
    }

    #[test]
    fn compact_decimals_drop_fractional_trailing_zeros_in_json() {
        let amount = DecimalArbType::field("amount", 100, 18, true).unwrap();
        // A nested leaf gets the same form as a top-level column.
        let nested = Field::new(
            "nested",
            DataType::Struct(vec![DecimalArbType::field("v", 100, 18, true).unwrap()].into()),
            true,
        );
        let schema = Arc::new(Schema::new(vec![amount, nested.clone()]));
        let values = ["5", "1.5", "1000", "0.123456789012345678"];
        let leaf = || {
            let mut b = DecimalArbArrayBuilder::with_capacity(values.len(), "x", 100, 18).unwrap();
            for v in values {
                b.append_str(v).unwrap();
            }
            Arc::new(b.finish().into_inner().0) as ArrayRef
        };
        let DataType::Struct(children) = nested.data_type() else {
            unreachable!()
        };
        let nested_col =
            datafusion::arrow::array::StructArray::try_new(children.clone(), vec![leaf()], None)
                .unwrap();
        let batch =
            RecordBatch::try_new(schema, vec![leaf(), Arc::new(nested_col) as ArrayRef]).unwrap();

        let render = |converter: FromArrowToJsonConverter| {
            converter
                .convert_from_batch(&batch)
                .unwrap()
                .into_iter()
                .map(|r| String::from_utf8(r).unwrap())
                .collect::<Vec<_>>()
        };
        let compact = render(FromArrowToJsonConverter::new().with_compact_decimals(true));
        for (row, v) in compact.iter().zip(values) {
            assert_eq!(
                row,
                &format!(r#"{{"amount":"{v}","nested":{{"v":"{v}"}}}}"#)
            );
        }
        assert_eq!(
            render(FromArrowToJsonConverter::new())[0],
            r#"{"amount":"5.000000000000000000","nested":{"v":"5.000000000000000000"}}"#,
            "the default keeps the column scale"
        );
    }

    /// A row missing a declared column decodes as null. With `coerce_primitive` on, a number
    /// written into a Utf8 column parses as its string form ("42" for the integer 42).
    #[test]
    fn test_decode_ndjson() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]));

        let mut converter = JsonToArrowConverter::try_new(schema, true, None, true).unwrap();

        let ndjson = "{\"a\":1,\"b\":42}\n{\"a\":2}\n";
        let batch = converter.decode_ndjson(ndjson.as_bytes()).unwrap();

        assert_eq!(batch.num_rows(), 2);
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let b = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(a, &Int32Array::from(vec![1, 2]));
        assert_eq!(b.value(0), "42");
        assert!(b.is_null(1));
    }

    /// Script transform output carries decimal_arb values as decimal text (the form the
    /// input writer hands the script); `decode_ndjson` must turn that text back into the
    /// declared decimal_arb column, not leave it as Utf8 or reject it.
    #[test]
    fn test_decode_ndjson_decimal_arb() {
        let big = "123456789012345678901234567890";
        let schema = Arc::new(Schema::new(vec![
            DecimalArbType::field("amount", 100, 0, true).unwrap(),
        ]));

        let mut converter =
            JsonToArrowConverter::try_new(schema.clone(), true, None, true).unwrap();
        let ndjson = format!("{{\"amount\":\"{big}\"}}\n{{\"amount\":null}}\n");
        let batch = converter.decode_ndjson(ndjson.as_bytes()).unwrap();

        assert_eq!(batch.schema(), schema);
        let amount = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert_eq!(
            DecimalArbValue::from_canonical_bytes_at_scale(amount.value(0), 0).unwrap(),
            DecimalArbValue::from_str(big).unwrap()
        );
        assert!(amount.is_null(1));
    }

    /// The fallible constructor used by the script transform's `process_batch` reports an
    /// undecodable schema as an error naming the offending field, instead of panicking the
    /// process. This is the constructor that sees user-influenced schemas (a transform's
    /// `schema:` YAML, or an upstream input schema).
    #[test]
    fn test_try_new_rejects_unsupported_type_without_panicking() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ok", DataType::Int64, true),
            Field::new(
                "bad",
                DataType::Interval(arrow_schema::IntervalUnit::YearMonth),
                true,
            ),
        ]));

        let err = match JsonToArrowConverter::try_new(schema, true, None, true) {
            Ok(_) => panic!("try_new should reject an undecodable schema"),
            Err(e) => e,
        };
        let message = err.to_string();
        assert!(
            message.contains("offending fields: bad"),
            "error should name the offending field, got: {message}"
        );
    }

    /// A segment the decoder can't make progress on (a malformed trailing line) surfaces as
    /// an error instead of being silently dropped; trailing whitespace after the last line
    /// stays accepted.
    #[test]
    fn test_decode_ndjson_rejects_malformed_tail() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let mut converter =
            JsonToArrowConverter::try_new(schema.clone(), true, None, true).unwrap();

        let err = converter.decode_ndjson(b"{\"a\":1}\nnot json").unwrap_err();
        assert!(
            err.to_string().contains("does not match the output schema"),
            "unexpected error: {err}"
        );

        let mut converter = JsonToArrowConverter::try_new(schema, true, None, true).unwrap();
        let batch = converter.decode_ndjson(b"{\"a\":1}\n\n").unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    #[test]
    fn test_unknown_output_keys_scans_every_row() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let bytes = b"{\"a\":1,\"_gs_op\":\"i\"}\n{\"a\":2,\"extra\":3}\n{\"late\":4}";

        let (unknown, scanned) = unknown_output_keys(&schema, bytes, usize::MAX);
        assert_eq!(
            unknown,
            BTreeSet::from(["extra".to_string(), "late".to_string()])
        );
        assert_eq!(scanned, 3);

        let (unknown, scanned) = unknown_output_keys(&schema, bytes, 2);
        assert_eq!(unknown, BTreeSet::from(["extra".to_string()]));
        assert_eq!(scanned, 2);
    }

    #[test]
    fn test_decimal_arb_round_trip_through_json() {
        // Schema: id (Int64) + amount (decimal_arb(80, 40)).
        let id = Field::new("id", DataType::Int64, false);
        let amount = DecimalArbType::field("amount", 80, 40, true).unwrap();
        let schema = Arc::new(Schema::new(vec![id, amount]));

        let mut converter = JsonToArrowConverter::new(schema.clone(), false, None);
        converter.buffer(
            r#"[{"id":1,"amount":"1234567890.987654321098765432109876543210"},
                {"id":2,"amount":null},
                {"id":3,"amount":"-0.0000000000000000000000000000000000000001"}]"#
                .to_string(),
        );

        let batch = converter.convert_to_batch().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);

        let amount_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert!(amount_col.is_null(1), "row 1 amount must be NULL");

        let v0 = DecimalArbValue::from_canonical_bytes_at_scale(amount_col.value(0), 40).unwrap();
        assert_eq!(
            v0,
            DecimalArbValue::from_str("1234567890.987654321098765432109876543210").unwrap()
        );

        let v2 = DecimalArbValue::from_canonical_bytes_at_scale(amount_col.value(2), 40).unwrap();
        assert_eq!(
            v2,
            DecimalArbValue::from_str("-0.0000000000000000000000000000000000000001").unwrap()
        );

        // Re-serialize and confirm the round-trip preserves the *numeric*
        // value. The canonical string after a (parse → encode at scale=40 →
        // decode at scale=40 → format) round-trip pads the original 30-digit
        // fractional input with 10 trailing zeros, because the column scale
        // (40) is part of the storage contract; this is correct per the
        // Arrow extension-type contract §3.
        let writer = FromArrowToJsonConverter::new();
        let serialized = writer.convert_from_batch(&batch).unwrap();
        let row0 = String::from_utf8(serialized[0].clone()).unwrap();
        assert!(
            row0.contains(r#""amount":"1234567890.9876543210987654321098765432100000000000""#),
            "row0 after round-trip should contain the column-scale-padded value: {}",
            row0,
        );
        let row1 = String::from_utf8(serialized[1].clone()).unwrap();
        assert!(row1.contains(r#""amount":null"#));
    }

    // ------- nested decimal_arb JSON serialization (F6) -------

    /// A `decimal_arb` nested inside a struct must serialize as its decimal
    /// value, not the raw canonical bytes as hex (F6 regression guard).
    #[test]
    fn nested_struct_decimal_arb_serializes_value_not_hex() {
        let big = "123456789012345678901234567890"; // 30 digits, > 2^64
        let amt_field = DecimalArbType::field("amt", 100, 0, false).unwrap();
        let mut b = DecimalArbArrayBuilder::with_capacity(1, "amt", 100, 0).unwrap();
        b.append_str(big).unwrap();
        let (amt_raw, _, _) = b.finish().into_inner();

        let inner_fields = Fields::from(vec![Arc::new(amt_field)]);
        let inner = StructArray::new(
            inner_fields.clone(),
            vec![Arc::new(amt_raw) as ArrayRef],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("inner", DataType::Struct(inner_fields), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(inner) as ArrayRef,
            ],
        )
        .unwrap();

        let rows = FromArrowToJsonConverter::new()
            .convert_from_batch(&batch)
            .unwrap();
        let json = String::from_utf8(rows[0].clone()).unwrap();
        assert_eq!(json, format!(r#"{{"id":1,"inner":{{"amt":"{big}"}}}}"#));
    }

    /// An array of records each carrying a `decimal_arb` (the blockchain
    /// "transfers"/"traces" shape) must serialize each element's value, not hex.
    #[test]
    fn array_of_struct_decimal_arb_serializes_values_not_hex() {
        use datafusion::arrow::buffer::OffsetBuffer;

        let amt_field = DecimalArbType::field("amt", 100, 0, false).unwrap();
        let mut b = DecimalArbArrayBuilder::with_capacity(2, "amt", 100, 0).unwrap();
        b.append_str("123456789012345678901234567890").unwrap();
        b.append_str("7").unwrap();
        let (amt_raw, _, _) = b.finish().into_inner();

        let item_fields = Fields::from(vec![Arc::new(amt_field)]);
        let items_struct = StructArray::new(
            item_fields.clone(),
            vec![Arc::new(amt_raw) as ArrayRef],
            None,
        );
        let item_field = Arc::new(Field::new("item", DataType::Struct(item_fields), false));
        // Single row whose list holds both structs.
        let offsets = OffsetBuffer::new(vec![0, 2].into());
        let list = ListArray::new(
            item_field.clone(),
            offsets,
            Arc::new(items_struct) as ArrayRef,
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("items", DataType::List(item_field), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(list) as ArrayRef,
            ],
        )
        .unwrap();

        let rows = FromArrowToJsonConverter::new()
            .convert_from_batch(&batch)
            .unwrap();
        let json = String::from_utf8(rows[0].clone()).unwrap();
        assert_eq!(
            json,
            r#"{"id":1,"items":[{"amt":"123456789012345678901234567890"},{"amt":"7"}]}"#
        );
    }

    #[test]
    fn test_json_to_arrow_decimal_arb_rejects_value_exceeding_declared_precision() {
        // (precision, scale) = (5, 0); a 6-digit value must be rejected.
        let field = DecimalArbType::field("x", 5, 0, true).unwrap();
        let schema = Arc::new(Schema::new(vec![field]));
        let mut converter = JsonToArrowConverter::new(schema, true, None);
        converter.buffer(r#"{"x":"123456"}"#.to_string());
        let err = converter.convert_to_batch().unwrap_err();
        let msg = format!("{}", err);
        assert!(msg.contains("'x'"), "error must name the column: {}", msg);
    }

    // ------- Mirror row form -------

    fn mirror_json(batch: &RecordBatch) -> Vec<String> {
        FromArrowToJsonConverter::mirror()
            .convert_from_batch(batch)
            .unwrap()
            .into_iter()
            .map(|row| String::from_utf8(row).unwrap())
            .collect()
    }

    /// A whole row: the `_gs_op` column is left out, nulls stay. Each value is
    /// what `mirror_values_match_the_mirror_serializer` checks one by one.
    #[test]
    fn mirror_row_has_no_op_field() {
        use datafusion::arrow::buffer::OffsetBuffer;

        let mut amount = DecimalArbArrayBuilder::with_capacity(2, "amount", 100, 18).unwrap();
        amount
            .append_str("123456789012345678901234567890.120000000000000000")
            .unwrap();
        amount.append_str("5.000").unwrap();
        let tag_field = Arc::new(Field::new("item", DataType::Utf8, true));
        let tags = ListArray::new(
            tag_field.clone(),
            OffsetBuffer::new(vec![0, 2, 2].into()),
            Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            DecimalArbType::field("amount", 100, 18, true).unwrap(),
            Field::new(
                "created",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "seen",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("hash", DataType::Binary, true),
            Field::new("note", DataType::Utf8, true),
            Field::new("tags", DataType::List(tag_field), true),
            Field::new("_gs_op", DataType::Utf8, false),
        ]));
        // 2024-01-02T03:04:05.120 and 2024-01-02T03:04:00
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                Arc::new(amount.finish().into_inner().0) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(1_704_164_645_120),
                    None,
                ])) as ArrayRef,
                Arc::new(
                    TimestampMicrosecondArray::from(vec![
                        Some(1_704_164_645_120_000),
                        Some(1_704_164_640_000_000),
                    ])
                    .with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(BinaryArray::from(vec![
                    Some(&[0xde, 0xad, 0xbe, 0xef, 0x01][..]),
                    None,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![None, Some("x")])) as ArrayRef,
                Arc::new(tags) as ArrayRef,
                Arc::new(StringArray::from(vec!["i", "d"])) as ArrayRef,
            ],
        )
        .unwrap();

        assert_eq!(
            mirror_json(&batch),
            vec![
                r#"{"id":"a","amount":123456789012345678901234567890.12,"created":"2024-01-02T03:04:05.12","seen":"2024-01-02T03:04:05.120Z","hash":"3q2+7wE=","note":null,"tags":["a",null]}"#,
                r#"{"id":"b","amount":5,"created":null,"seen":"2024-01-02T03:04:00Z","hash":null,"note":"x","tags":[]}"#,
            ]
        );
    }

    /// A decimal inside a list or a struct is a number too. The struct is not
    /// a Mirror form: Mirror wrote a nested row as `{"kind":"INSERT","arity":1}`
    /// without its values.
    #[test]
    fn mirror_row_nested_decimals_are_numbers() {
        use datafusion::arrow::buffer::OffsetBuffer;

        let item = Arc::new(DecimalArbType::field("item", 100, 2, true).unwrap());
        let mut values = DecimalArbArrayBuilder::with_capacity(2, "item", 100, 2).unwrap();
        values.append_str("1.50").unwrap();
        values.append_null();
        let list = ListArray::new(
            item.clone(),
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(values.finish().into_inner().0) as ArrayRef,
            None,
        );
        let inner = Fields::from(vec![DecimalArbType::field("v", 100, 0, true).unwrap()]);
        let mut v = DecimalArbArrayBuilder::with_capacity(1, "v", 100, 0).unwrap();
        v.append_str("-7").unwrap();
        let nested = StructArray::new(
            inner.clone(),
            vec![Arc::new(v.finish().into_inner().0) as ArrayRef],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("amounts", DataType::List(item), false),
            Field::new("nested", DataType::Struct(inner), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(list) as ArrayRef, Arc::new(nested) as ArrayRef],
        )
        .unwrap();

        assert_eq!(
            mirror_json(&batch),
            vec![r#"{"amounts":[1.5,null],"nested":{"v":-7}}"#]
        );
    }

    /// The Mirror row form of one value in a column `v`.
    fn mirror_value(field: Field, value: ArrayRef) -> String {
        let schema = Arc::new(Schema::new(vec![field.with_name("v")]));
        let batch = RecordBatch::try_new(schema, vec![value]).unwrap();
        mirror_json(&batch).remove(0)
    }

    fn mirror_plain(data_type: DataType, value: ArrayRef) -> String {
        mirror_value(Field::new("v", data_type, true), value)
    }

    fn mirror_list(item: Field, values: ArrayRef) -> String {
        use datafusion::arrow::buffer::OffsetBuffer;
        let item = Arc::new(item.with_name("item"));
        let offsets = OffsetBuffer::new(vec![0, values.len() as i32].into());
        let list = ListArray::new(item.clone(), offsets, values, None);
        mirror_plain(DataType::List(item), Arc::new(list))
    }

    /// A map with the one entry `k`.
    fn mirror_map(value: Field, values: ArrayRef) -> String {
        use datafusion::arrow::buffer::OffsetBuffer;
        let entries = Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            value.with_name("value"),
        ]);
        let keys = Arc::new(StringArray::from(vec!["k"])) as ArrayRef;
        let entry = StructArray::new(entries.clone(), vec![keys, values], None);
        let entry_field = Arc::new(Field::new("entries", DataType::Struct(entries), false));
        let offsets = OffsetBuffer::new(vec![0, 1].into());
        let map = MapArray::new(entry_field.clone(), offsets, entry, None, false);
        mirror_plain(DataType::Map(entry_field, false), Arc::new(map))
    }

    fn decimals(scale: u32, values: &[Option<&str>]) -> (Field, ArrayRef) {
        let mut builder =
            DecimalArbArrayBuilder::with_capacity(values.len(), "v", 100, scale).unwrap();
        for value in values {
            match value {
                Some(value) => builder.append_str(value).unwrap(),
                None => builder.append_null(),
            }
        }
        let field = DecimalArbType::field("v", 100, scale, true).unwrap();
        (field, Arc::new(builder.finish().into_inner().0))
    }

    /// Every expected body is the output of strick's own
    /// `JsonRowSerializationSchema` (the class its webhook sink uses) for the
    /// same value, with the type information `Schemas.dataTypesToTypeInfo`
    /// builds, run on the Flink 1.19.1 jars. The comment on each case names the
    /// Flink type of the run.
    #[test]
    fn mirror_values_match_the_mirror_serializer() {
        let second = TimeUnit::Second;
        let milli = TimeUnit::Millisecond;
        let utc = || Some("UTC".into());
        let plain_ms = || DataType::Timestamp(TimeUnit::Millisecond, None);
        let at_ms =
            || Arc::new(TimestampMillisecondArray::from(vec![1_704_164_645_120])) as ArrayRef;
        let at_ms_utc = || {
            Arc::new(TimestampMillisecondArray::from(vec![1_704_164_645_120]).with_timezone("UTC"))
                as ArrayRef
        };
        let f64s = |v: f64| Arc::new(Float64Array::from(vec![v])) as ArrayRef;
        let bytes = |v: &[u8]| Arc::new(BinaryArray::from(vec![v])) as ArrayRef;

        let cases: Vec<(&str, String, &str)> = vec![
            // TIMESTAMP (LocalDateTime)
            (
                "timestamp",
                mirror_plain(plain_ms(), at_ms()),
                r#"{"v":"2024-01-02T03:04:05.12"}"#,
            ),
            (
                "timestamp, whole second",
                mirror_plain(
                    DataType::Timestamp(second, None),
                    Arc::new(TimestampSecondArray::from(vec![1_704_164_640])),
                ),
                r#"{"v":"2024-01-02T03:04:00"}"#,
            ),
            // TIMESTAMP_LTZ (Instant)
            (
                "timestamp with zone",
                mirror_plain(DataType::Timestamp(milli, utc()), at_ms_utc()),
                r#"{"v":"2024-01-02T03:04:05.120Z"}"#,
            ),
            (
                "timestamp with zone, whole second",
                mirror_plain(
                    DataType::Timestamp(second, utc()),
                    Arc::new(TimestampSecondArray::from(vec![1_704_164_640]).with_timezone("UTC")),
                ),
                r#"{"v":"2024-01-02T03:04:00Z"}"#,
            ),
            (
                "timestamp with zone, one nanosecond",
                mirror_plain(
                    DataType::Timestamp(TimeUnit::Nanosecond, utc()),
                    Arc::new(
                        TimestampNanosecondArray::from(vec![1_704_164_645_000_000_001])
                            .with_timezone("UTC"),
                    ),
                ),
                r#"{"v":"2024-01-02T03:04:05.000000001Z"}"#,
            ),
            // TIME (LocalTime)
            (
                "time",
                mirror_plain(
                    DataType::Time32(milli),
                    Arc::new(Time32MillisecondArray::from(vec![11_045_120])),
                ),
                r#"{"v":"03:04:05.12"}"#,
            ),
            (
                "time, whole second",
                mirror_plain(
                    DataType::Time32(second),
                    Arc::new(Time32SecondArray::from(vec![11_045])),
                ),
                r#"{"v":"03:04:05"}"#,
            ),
            // DATE (LocalDate)
            (
                "date",
                mirror_plain(DataType::Date32, Arc::new(Date32Array::from(vec![19_724]))),
                r#"{"v":"2024-01-02"}"#,
            ),
            // DOUBLE and FLOAT
            (
                "double",
                mirror_plain(DataType::Float64, f64s(1.5)),
                r#"{"v":1.5}"#,
            ),
            (
                "double NaN",
                mirror_plain(DataType::Float64, f64s(f64::NAN)),
                r#"{"v":"NaN"}"#,
            ),
            (
                "double infinity",
                mirror_plain(DataType::Float64, f64s(f64::INFINITY)),
                r#"{"v":"Infinity"}"#,
            ),
            (
                "double negative infinity",
                mirror_plain(DataType::Float64, f64s(f64::NEG_INFINITY)),
                r#"{"v":"-Infinity"}"#,
            ),
            (
                "float NaN",
                mirror_plain(
                    DataType::Float32,
                    Arc::new(Float32Array::from(vec![f32::NAN])),
                ),
                r#"{"v":"NaN"}"#,
            ),
            (
                "float",
                mirror_plain(
                    DataType::Float32,
                    Arc::new(Float32Array::from(vec![1.5f32])),
                ),
                r#"{"v":1.5}"#,
            ),
            // DECIMAL (BigDecimal)
            {
                let (field, value) = decimals(3, &[Some("5.000")]);
                ("decimal", mirror_value(field, value), r#"{"v":5}"#)
            },
            {
                let (field, value) = decimals(
                    18,
                    &[Some("123456789012345678901234567890.120000000000000000")],
                );
                (
                    "wide decimal",
                    mirror_value(field, value),
                    r#"{"v":123456789012345678901234567890.12}"#,
                )
            },
            {
                let (field, value) = decimals(18, &[Some("0.000000000000000000")]);
                ("zero decimal", mirror_value(field, value), r#"{"v":0}"#)
            },
            // BYTES, STRING, BIGINT, BOOLEAN
            (
                "bytes",
                mirror_plain(DataType::Binary, bytes(&[0xde, 0xad, 0xbe, 0xef, 0x01])),
                r#"{"v":"3q2+7wE="}"#,
            ),
            (
                "string",
                mirror_plain(DataType::Utf8, Arc::new(StringArray::from(vec!["a"]))),
                r#"{"v":"a"}"#,
            ),
            (
                "null",
                mirror_plain(
                    DataType::Utf8,
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ),
                r#"{"v":null}"#,
            ),
            (
                "bigint",
                mirror_plain(DataType::Int64, Arc::new(Int64Array::from(vec![7]))),
                r#"{"v":7}"#,
            ),
            (
                "boolean",
                mirror_plain(DataType::Boolean, Arc::new(BooleanArray::from(vec![true]))),
                r#"{"v":true}"#,
            ),
            // ARRAY
            (
                "array of string",
                mirror_list(
                    Field::new("item", DataType::Utf8, true),
                    Arc::new(StringArray::from(vec![Some("a"), None])),
                ),
                r#"{"v":["a",null]}"#,
            ),
            {
                let (field, value) = decimals(2, &[Some("1.50"), None]);
                (
                    "array of decimal",
                    mirror_list(field, value),
                    r#"{"v":[1.5,null]}"#,
                )
            },
            (
                "array of bigint",
                mirror_list(
                    Field::new("item", DataType::Int64, true),
                    Arc::new(Int64Array::from(vec![1, 2])),
                ),
                r#"{"v":[1,2]}"#,
            ),
            (
                "array of timestamp",
                mirror_list(Field::new("item", plain_ms(), true), at_ms()),
                r#"{"v":["2024-01-02T03:04:05.12"]}"#,
            ),
            // MAP
            (
                "map of string",
                mirror_map(
                    Field::new("value", DataType::Utf8, true),
                    Arc::new(StringArray::from(vec!["x"])),
                ),
                r#"{"v":{"k":"x"}}"#,
            ),
            {
                let (field, value) = decimals(2, &[Some("1.50")]);
                (
                    "map of decimal",
                    mirror_map(field, value),
                    r#"{"v":{"k":1.5}}"#,
                )
            },
            (
                "map of timestamp",
                mirror_map(Field::new("value", plain_ms(), true), at_ms()),
                r#"{"v":{"k":"2024-01-02T03:04:05.12"}}"#,
            ),
            (
                "map of timestamp with zone",
                mirror_map(
                    Field::new("value", DataType::Timestamp(milli, utc()), true),
                    at_ms_utc(),
                ),
                r#"{"v":{"k":"2024-01-02T03:04:05.120Z"}}"#,
            ),
            (
                "map of bytes",
                mirror_map(Field::new("value", DataType::Binary, true), bytes(&[1, 2])),
                r#"{"v":{"k":"AQI="}}"#,
            ),
        ];
        for (name, turbo, mirror) in cases {
            assert_eq!(turbo, mirror, "{name}");
        }
    }

    /// More values from the same run of the Mirror serializer.
    #[test]
    fn mirror_values_match_the_mirror_serializer_for_more_types() {
        let utc = || Some("UTC".into());
        let milli = TimeUnit::Millisecond;
        let cases: Vec<(&str, String, &str)> = vec![
            (
                "int",
                mirror_plain(DataType::Int32, Arc::new(Int32Array::from(vec![7]))),
                r#"{"v":7}"#,
            ),
            (
                "smallint",
                mirror_plain(DataType::Int16, Arc::new(Int16Array::from(vec![-3]))),
                r#"{"v":-3}"#,
            ),
            (
                "tinyint",
                mirror_plain(DataType::Int8, Arc::new(Int8Array::from(vec![5]))),
                r#"{"v":5}"#,
            ),
            (
                "array of bytes",
                mirror_list(
                    Field::new("item", DataType::Binary, true),
                    Arc::new(BinaryArray::from(vec![Some(&[1u8, 2][..]), None])),
                ),
                r#"{"v":["AQI=",null]}"#,
            ),
            (
                "array of timestamp with zone",
                mirror_list(
                    Field::new("item", DataType::Timestamp(milli, utc()), true),
                    Arc::new(
                        TimestampMillisecondArray::from(vec![Some(1_704_164_645_120), None])
                            .with_timezone("UTC"),
                    ),
                ),
                r#"{"v":["2024-01-02T03:04:05.120Z",null]}"#,
            ),
            (
                "array of double",
                mirror_list(
                    Field::new("item", DataType::Float64, true),
                    Arc::new(Float64Array::from(vec![1.5, f64::NAN])),
                ),
                r#"{"v":[1.5,"NaN"]}"#,
            ),
            (
                "map with a null value",
                mirror_map(
                    Field::new("value", DataType::Utf8, true),
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ),
                r#"{"v":{"k":null}}"#,
            ),
            (
                "map of double infinity",
                mirror_map(
                    Field::new("value", DataType::Float64, true),
                    Arc::new(Float64Array::from(vec![f64::INFINITY])),
                ),
                r#"{"v":{"k":"Infinity"}}"#,
            ),
            {
                let (field, value) = decimals(0, &[Some("1000")]);
                (
                    "map of decimal 1000",
                    mirror_map(field, value),
                    r#"{"v":{"k":1E+3}}"#,
                )
            },
            (
                "map of time",
                mirror_map(
                    Field::new("value", DataType::Time32(milli), true),
                    Arc::new(Time32MillisecondArray::from(vec![11_045_120])),
                ),
                r#"{"v":{"k":"03:04:05.12"}}"#,
            ),
            (
                "timestamp before 1970",
                mirror_plain(
                    DataType::Timestamp(milli, None),
                    Arc::new(TimestampMillisecondArray::from(vec![-500])),
                ),
                r#"{"v":"1969-12-31T23:59:59.5"}"#,
            ),
            (
                "timestamp with zone before 1970",
                mirror_plain(
                    DataType::Timestamp(milli, utc()),
                    Arc::new(TimestampMillisecondArray::from(vec![-500]).with_timezone("UTC")),
                ),
                r#"{"v":"1969-12-31T23:59:59.500Z"}"#,
            ),
            (
                "timestamp in 1900",
                mirror_plain(
                    DataType::Timestamp(TimeUnit::Second, None),
                    Arc::new(TimestampSecondArray::from(vec![-2_208_988_800])),
                ),
                r#"{"v":"1900-01-01T00:00:00"}"#,
            ),
            (
                "timestamp with microseconds",
                mirror_plain(
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    Arc::new(TimestampMicrosecondArray::from(vec![1_704_164_645_123_456])),
                ),
                r#"{"v":"2024-01-02T03:04:05.123456"}"#,
            ),
            (
                "timestamp with zone and microseconds",
                mirror_plain(
                    DataType::Timestamp(TimeUnit::Microsecond, utc()),
                    Arc::new(
                        TimestampMicrosecondArray::from(vec![1_704_164_645_123_456])
                            .with_timezone("UTC"),
                    ),
                ),
                r#"{"v":"2024-01-02T03:04:05.123456Z"}"#,
            ),
            (
                "date before 1970",
                mirror_plain(DataType::Date32, Arc::new(Date32Array::from(vec![-1]))),
                r#"{"v":"1969-12-31"}"#,
            ),
        ];
        for (name, turbo, mirror) in cases {
            assert_eq!(turbo, mirror, "{name}");
        }
    }

    /// The decimal text of the same run: Mirror drops trailing zeros and
    /// writes Java's `BigDecimal.toString`. The input is the Flink value; the
    /// column scale here is the count of its fraction digits.
    #[test]
    fn mirror_decimal_text_matches_the_mirror_serializer() {
        let cases = [
            ("1000", "1E+3"),
            ("1200", "1.2E+3"),
            ("-1000", "-1E+3"),
            ("100", "1E+2"),
            ("10", "1E+1"),
            ("1", "1"),
            ("0", "0"),
            ("0.000", "0"),
            ("-0.00", "0"),
            ("5.000", "5"),
            ("1.50", "1.5"),
            ("-1.50", "-1.5"),
            ("0.1", "0.1"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1E-7"),
            ("0.00000123", "0.00000123"),
            ("-0.0000001", "-1E-7"),
            ("123.456000", "123.456"),
            ("1000000000000000000000000000000", "1E+30"),
            (
                "123456789012345678901234567890",
                "1.2345678901234567890123456789E+29",
            ),
            (
                "1234567890123456789012345678900000",
                "1.2345678901234567890123456789E+33",
            ),
            (
                "-123456789012345678901234567890.120000000000000000",
                "-123456789012345678901234567890.12",
            ),
            ("0.000000000000000001", "1E-18"),
            (
                "99999999999999999999999999999999999999",
                "99999999999999999999999999999999999999",
            ),
            (
                "115792089237316195423570985008687907853269984665640564039457584007913129639935",
                "115792089237316195423570985008687907853269984665640564039457584007913129639935",
            ),
        ];
        for (input, mirror) in cases {
            let scale = input
                .split_once('.')
                .map_or(0, |(_, fraction)| fraction.len());
            let (field, value) = decimals(scale as u32, &[Some(input)]);
            assert_eq!(
                mirror_value(field, value),
                format!(r#"{{"v":{mirror}}}"#),
                "decimal_arb {input}"
            );
            // The same value in a `DECIMAL(38, s)` column, when it fits.
            let unscaled = input.replace('.', "");
            if unscaled.trim_start_matches('-').len() <= 38 {
                let narrow = Decimal128Array::from(vec![unscaled.parse::<i128>().unwrap()])
                    .with_precision_and_scale(38, scale as i8)
                    .unwrap();
                assert_eq!(
                    mirror_plain(DataType::Decimal128(38, scale as i8), Arc::new(narrow)),
                    format!(r#"{{"v":{mirror}}}"#),
                    "Decimal128 {input}"
                );
                let wide = Decimal256Array::from(vec![i256::from_string(&unscaled).unwrap()])
                    .with_precision_and_scale(76, scale as i8)
                    .unwrap();
                assert_eq!(
                    mirror_plain(DataType::Decimal256(76, scale as i8), Arc::new(wide)),
                    format!(r#"{{"v":{mirror}}}"#),
                    "Decimal256 {input}"
                );
            }
        }
    }

    /// The default form is not the Mirror form: a decimal keeps its scale.
    #[test]
    fn default_decimal_text_keeps_the_scale() {
        let narrow = Decimal128Array::from(vec![5000])
            .with_precision_and_scale(10, 3)
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Decimal128(10, 3),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(narrow)]).unwrap();
        let rows = FromArrowToJsonConverter::new()
            .convert_from_batch(&batch)
            .unwrap();
        assert_eq!(
            String::from_utf8(rows[0].clone()).unwrap(),
            r#"{"v":5.000}"#
        );
    }
}
