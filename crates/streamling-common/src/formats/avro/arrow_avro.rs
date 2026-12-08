//! arrow-avro-based decode support (DataFusion 54's `arrow-avro` crate).
//!
//! arrow-avro decodes avro directly into Arrow `RecordBatch`es, but its native avro→Arrow type
//! mapping differs from streamling's vendored mapping (`convert_avro_schema_to_arrow` +
//! `AvroArrowArrayReader`) in several ways — most importantly it hard-errors on avro `decimal`
//! with precision > 76 (`DECIMAL256_MAX_PRECISION`), which is exactly how streamling's blockchain
//! `u256`/`i256` values arrive on the wire (precision 77–100), and it maps nested high-precision
//! decimals, enums, maps, etc. to different Arrow types than streamling does.
//!
//! To make arrow-avro a faithful drop-in for the existing decode path, we:
//!   1. [`rewrite_writer_schema`] — recursively strip every high-precision `decimal` logicalType
//!      down to its underlying `bytes`/`fixed` (wire-identical) so arrow-avro can build a decoder.
//!   2. [`coerce_batch_to_target`] — recursively coerce arrow-avro's decoded batch so its column
//!      data types exactly match streamling's *target* Arrow schema (the one
//!      `convert_avro_schema_to_arrow` produces and the rest of the pipeline expects). This is
//!      what reinterprets the downgraded `Binary` columns back into `streamling.decimal_arb`
//!      (top-level wide decimals → canonical `LargeBinary`) or `Decimal128(p,0)` (nested),
//!      rebuilds `List`/`Struct` columns to match the target field names/types, and casts
//!      anything else (e.g. enum dictionaries → `Utf8`).
//!
//! Schemas using avro named-type references (`AvroSchema::Ref`) are NOT supported — streamling's
//! `convert_avro_schema_to_arrow` itself `todo!()`s on them, so there's no target to coerce to.

use crate::types::decimal_arb::{DecimalArbType, DecimalArbValue};
use apache_avro::Schema as ApacheAvroSchema;
use arrow::array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, LargeBinaryArray, LargeBinaryBuilder,
    LargeStringArray, ListArray, MapArray, PrimitiveArray, StringArray, StructArray,
    new_null_array,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::{Decimal128Type, Decimal256Type, i256};
use arrow::record_batch::RecordBatch;
use arrow_avro::reader::{Decoder, ReaderBuilder};
use arrow_avro::schema::{AvroSchema, Fingerprint, FingerprintAlgorithm, SchemaStore};
use arrow_schema::{DataType, Field, FieldRef, Fields, SchemaRef};
use bigdecimal::BigDecimal;
use bigdecimal::num_bigint::BigInt;
use datafusion::error::{DataFusionError, Result};
use serde_json::Value as Json;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use super::convert_avro_schema_to_arrow;

/// Arrow's `Decimal256` max precision; avro decimals above this can't be decoded natively
/// by arrow-avro, so we strip the logicalType and reinterpret the raw bytes afterward.
const DECIMAL256_MAX_PRECISION: u64 = 76;

/// Field-metadata key carrying the avro decimal `scale` for a high-precision (precision > 76)
/// *scaled* decimal that `convert_avro_schema_to_arrow` maps to `Utf8` (it can't fit `Decimal256`,
/// and `u256`/`i256` only cover scale 0). `coerce_array` reads it to format the raw decoded decimal
/// bytes as a scale-aware decimal string, matching the vendored reader (which looked the scale up
/// from the avro schema). Absent for every other `Utf8` field, so plain strings pass through.
pub const AVRO_DECIMAL_SCALE_META: &str = "avro.decimal.scale";

fn arrow_err(e: arrow_schema::ArrowError) -> DataFusionError {
    DataFusionError::ArrowError(Box::new(e), None)
}

// ---------------------------------------------------------------------------
// Schema rewrite: strip high-precision decimals so arrow-avro accepts the schema.
// ---------------------------------------------------------------------------

/// Recursively rewrite an avro schema (JSON) so arrow-avro can build a decoder for it: every
/// `decimal` logicalType with precision > 76 (which arrow-avro rejects) has its decimal
/// logicalType/precision/scale removed, leaving the plain underlying `bytes`/`fixed`. Avro
/// `bytes` and `decimal`-on-`bytes` share an identical wire encoding, so decoding the same bytes
/// with the downgraded schema is lossless; [`coerce_batch_to_target`] reinterprets the decoded
/// `Binary` columns afterward.
pub fn rewrite_writer_schema(writer_json: &str) -> Result<String> {
    let mut root: Json =
        serde_json::from_str(writer_json).map_err(|e| DataFusionError::External(Box::new(e)))?;
    strip_high_precision_decimals(&mut root);
    serde_json::to_string(&root).map_err(|e| DataFusionError::External(Box::new(e)))
}

fn strip_high_precision_decimals(node: &mut Json) {
    match node {
        Json::Object(map) => {
            let is_high_precision_decimal = map.get("logicalType").and_then(Json::as_str)
                == Some("decimal")
                && map
                    .get("precision")
                    .and_then(Json::as_u64)
                    .is_some_and(|p| p > DECIMAL256_MAX_PRECISION);
            if is_high_precision_decimal {
                // Drop the decimal logicalType; the underlying `type` (bytes/fixed) stays and is
                // wire-identical, so arrow-avro decodes the raw bytes.
                map.remove("logicalType");
                map.remove("precision");
                map.remove("scale");
            }
            // Recurse into the type holders an avro schema object can carry.
            if let Some(t) = map.get_mut("type") {
                strip_high_precision_decimals(t);
            }
            if let Some(items) = map.get_mut("items") {
                strip_high_precision_decimals(items);
            }
            if let Some(values) = map.get_mut("values") {
                strip_high_precision_decimals(values);
            }
            if let Some(Json::Array(fields)) = map.get_mut("fields") {
                for f in fields.iter_mut() {
                    if let Some(ft) = f.get_mut("type") {
                        strip_high_precision_decimals(ft);
                    }
                }
            }
        }
        Json::Array(variants) => {
            for v in variants.iter_mut() {
                strip_high_precision_decimals(v);
            }
        }
        _ => {}
    }
}

/// Fails when `writer` declares a wide decimal (precision > 76) at a scale other than the one
/// `target` declares at the same path. Such decimals are stripped before arrow-avro resolves the
/// schemas and are then read at the target's scale, so a drifted writer would shift every value
/// by a power of ten. Narrow decimals keep their logicalType and arrow-avro resolves them itself.
/// Paths follow Avro resolution: record fields by name or reader alias, array items, map values,
/// every pairing of union branches.
fn check_wide_decimal_scales(
    writer: &Json,
    target: &Json,
    path: &str,
) -> std::result::Result<(), String> {
    let branches = |node: &Json| -> Vec<Json> {
        match node {
            Json::Array(variants) => variants.clone(),
            other => vec![other.clone()],
        }
    };
    // `{"type": <schema>}` wraps a schema without adding anything to resolve.
    let unwrap = |node: &Json| -> Json {
        let mut node = node.clone();
        while let Some(inner) = node.get("type").filter(|t| !t.is_string()).cloned() {
            node = inner;
        }
        node
    };
    let decimal = |node: &Json| -> Option<(u64, i64)> {
        (node.get("logicalType")?.as_str()? == "decimal").then_some((
            node.get("precision")?.as_u64()?,
            node.get("scale").and_then(Json::as_i64).unwrap_or(0),
        ))
    };
    for w in branches(&unwrap(writer)) {
        for t in branches(&unwrap(target)) {
            let (w, t) = (unwrap(&w), unwrap(&t));
            if let (Some((wp, ws)), Some((tp, ts))) = (decimal(&w), decimal(&t)) {
                if ws != ts && wp.max(tp) > DECIMAL256_MAX_PRECISION {
                    return Err(format!(
                        "column '{path}' is written at decimal scale {ws}, but this source reads it at scale {ts}; register the change as a new field instead of changing the scale"
                    ));
                }
                continue;
            }
            let kind = |n: &Json| n.get("type").and_then(Json::as_str).map(str::to_string);
            match (kind(&w).as_deref(), kind(&t).as_deref()) {
                (Some("array"), Some("array")) => {
                    check_wide_decimal_scales(&w["items"], &t["items"], &format!("{path}[]"))?
                }
                (Some("map"), Some("map")) => {
                    check_wide_decimal_scales(&w["values"], &t["values"], &format!("{path}{{}}"))?
                }
                (Some("record"), Some("record")) => {
                    let fields = |n: &Json| n["fields"].as_array().cloned().unwrap_or_default();
                    for wf in fields(&w) {
                        let Some(name) = wf["name"].as_str() else {
                            continue;
                        };
                        let matches = |tf: &Json| {
                            tf["name"].as_str() == Some(name)
                                || tf["aliases"]
                                    .as_array()
                                    .is_some_and(|a| a.iter().any(|x| x.as_str() == Some(name)))
                        };
                        if let Some(tf) = fields(&t).into_iter().find(matches) {
                            let child = if path.is_empty() {
                                name.to_string()
                            } else {
                                format!("{path}.{name}")
                            };
                            check_wide_decimal_scales(&wf["type"], &tf["type"], &child)?;
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Batch coercion: arrow-avro's batch -> streamling's target Arrow schema.
// ---------------------------------------------------------------------------

/// Coerce arrow-avro's decoded `batch` so its columns exactly match `target` (the schema
/// `convert_avro_schema_to_arrow` produced). Columns are matched to target fields by name and
/// coerced recursively; the returned batch carries `target` as its schema.
pub fn coerce_batch_to_target(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let src_schema = batch.schema();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        match src_schema.index_of(tf.name()) {
            Ok(i) => columns.push(coerce_array(batch.column(i), tf)?),
            // Field absent from the decoded batch. With resolution enabled this cannot happen
            // (arrow-avro produces every target field); it only arises under `skip_schema_resolution`,
            // where we decode against the writer schema. Mirror the vendored reader: a nullable target
            // field becomes an all-null column; a required one is a genuine error.
            Err(_) if tf.is_nullable() => {
                columns.push(new_null_array(tf.data_type(), batch.num_rows()));
            }
            Err(_) => {
                return Err(DataFusionError::Internal(format!(
                    "decoded avro batch is missing required target field '{}' (have: {:?})",
                    tf.name(),
                    src_schema
                        .fields()
                        .iter()
                        .map(|f| f.name())
                        .collect::<Vec<_>>()
                )));
            }
        }
    }
    RecordBatch::try_new(target.clone(), columns).map_err(arrow_err)
}

/// Coerce a single decoded array to `target`'s data type, recursing into list/struct children.
fn coerce_array(src: &ArrayRef, target: &Field) -> Result<ArrayRef> {
    match target.data_type() {
        // Wide blockchain integers / high-precision decimals: arrow-avro decoded the (downgraded)
        // decimal as raw bytes; reinterpret them as streamling.decimal_arb (canonical LargeBinary).
        DataType::LargeBinary if DecimalArbType::is_decimal_arb_field(target) => {
            binary_to_decimal_arb(src, target)
        }
        DataType::Decimal128(p, s) => binary_or_passthrough_decimal128(src, *p, *s),
        DataType::Decimal256(p, s) => binary_or_passthrough_decimal256(src, *p, *s),
        DataType::List(child) => coerce_list(src, child),
        DataType::Map(entries, sorted) => coerce_map(src, entries, *sorted),
        DataType::Struct(fields) => coerce_struct(src, fields),
        // High-precision (>76) *scaled* decimal → Utf8: arrow-avro decoded the stripped decimal as
        // raw big-endian bytes, so a generic `cast` to Utf8 would reinterpret those bytes as text
        // (garbage / invalid UTF-8). Format them as scale-aware decimal strings instead, matching
        // the vendored reader. Only decimal-derived Utf8 fields carry the scale metadata; plain
        // string fields fall through to the pass-through/cast arms below.
        DataType::Utf8 | DataType::LargeUtf8
            if target.metadata().contains_key(AVRO_DECIMAL_SCALE_META) =>
        {
            binary_to_decimal_string(src, target)
        }
        // Anything else: identical types pass through, otherwise lean on arrow's cast kernel
        // (handles enum Dictionary→Utf8, timestamp tz adjustments, integer widening, etc.).
        tdt if src.data_type() == tdt => Ok(src.clone()),
        tdt => cast(src, tdt).map_err(arrow_err),
    }
}

fn coerce_list(src: &ArrayRef, target_child: &FieldRef) -> Result<ArrayRef> {
    let (offsets, values, nulls) = match src.data_type() {
        DataType::List(_) => {
            let la = src
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("List downcast");
            (
                la.offsets().clone(),
                la.values().clone(),
                la.nulls().cloned(),
            )
        }
        DataType::LargeList(_) => {
            let la = src
                .as_any()
                .downcast_ref::<arrow::array::LargeListArray>()
                .expect("LargeList downcast");
            // Narrow i64 offsets to i32 for the target `List` type. Guard the narrowing instead of
            // an `as` cast so a LargeList with > i32::MAX total elements errors loudly rather than
            // silently wrapping into a corrupt offset buffer.
            let off: Vec<i32> = la
                .offsets()
                .iter()
                .map(|&o| {
                    i32::try_from(o).map_err(|_| {
                        DataFusionError::Internal(format!(
                            "arrow-avro coerce_list: LargeList offset {o} exceeds i32::MAX"
                        ))
                    })
                })
                .collect::<Result<Vec<i32>>>()?;
            (
                OffsetBuffer::new(ScalarBuffer::from(off)),
                la.values().clone(),
                la.nulls().cloned(),
            )
        }
        other => {
            return Err(DataFusionError::Internal(format!(
                "arrow-avro coerce_list: expected List/LargeList, got {other:?}"
            )));
        }
    };
    let coerced_values = coerce_array(&values, target_child)?;
    let list = ListArray::try_new(target_child.clone(), offsets, coerced_values, nulls)
        .map_err(arrow_err)?;
    Ok(Arc::new(list))
}

fn coerce_map(src: &ArrayRef, target_entries: &FieldRef, sorted: bool) -> Result<ArrayRef> {
    let ma = src.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "arrow-avro coerce_map: expected Map, got {:?}",
            src.data_type()
        ))
    })?;
    let DataType::Struct(target_kv) = target_entries.data_type() else {
        return Err(DataFusionError::Internal(format!(
            "arrow-avro coerce_map: map entries must be a struct, got {:?}",
            target_entries.data_type()
        )));
    };
    // Keys and values pair by position: Avro map entries carry no names.
    let columns = ma
        .entries()
        .columns()
        .iter()
        .zip(target_kv.iter())
        .map(|(col, tf)| coerce_array(col, tf))
        .collect::<Result<Vec<_>>>()?;
    let entries = StructArray::try_new(target_kv.clone(), columns, None).map_err(arrow_err)?;
    let map = MapArray::try_new(
        Arc::clone(target_entries),
        ma.offsets().clone(),
        entries,
        ma.nulls().cloned(),
        sorted,
    )
    .map_err(arrow_err)?;
    Ok(Arc::new(map))
}

fn coerce_struct(src: &ArrayRef, target_fields: &Fields) -> Result<ArrayRef> {
    let sa = src.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
        DataFusionError::Internal(format!(
            "arrow-avro coerce_struct: expected Struct, got {:?}",
            src.data_type()
        ))
    })?;
    let mut children: Vec<ArrayRef> = Vec::with_capacity(target_fields.len());
    for tf in target_fields {
        match sa.column_by_name(tf.name()) {
            Some(col) => children.push(coerce_array(col, tf)?),
            // Field absent from the decoded struct. Mirror `coerce_batch_to_target`'s top-level
            // handling (and the vendored reader): a nullable target field becomes an all-null
            // column; a required one is a genuine error.
            None if tf.is_nullable() => {
                children.push(new_null_array(tf.data_type(), sa.len()));
            }
            None => {
                return Err(DataFusionError::Internal(format!(
                    "arrow-avro coerce_struct: missing required nested field '{}'",
                    tf.name()
                )));
            }
        }
    }
    let struct_arr = StructArray::try_new(target_fields.clone(), children, sa.nulls().cloned())
        .map_err(arrow_err)?;
    Ok(Arc::new(struct_arr))
}

/// Format a high-precision *scaled* decimal column (arrow-avro decoded the stripped decimal as raw
/// big-endian two's-complement `Binary`) as scale-aware decimal strings, matching the removed
/// vendored `format_decimal_with_scale`. `target` is the `Utf8`/`LargeUtf8` field carrying the avro
/// scale in [`AVRO_DECIMAL_SCALE_META`].
fn binary_to_decimal_string(src: &ArrayRef, target: &Field) -> Result<ArrayRef> {
    let scale: i64 = target
        .metadata()
        .get(AVRO_DECIMAL_SCALE_META)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "arrow-avro: field '{}' missing/invalid {AVRO_DECIMAL_SCALE_META} metadata",
                target.name()
            ))
        })?;
    let strings: Vec<Option<String>> = as_binary_iter(src)?
        .into_iter()
        .map(|opt| opt.map(|bytes| format_decimal_bytes_with_scale(&bytes, scale)))
        .collect();
    match target.data_type() {
        DataType::LargeUtf8 => Ok(Arc::new(LargeStringArray::from(strings))),
        _ => Ok(Arc::new(StringArray::from(strings))),
    }
}

/// Big-endian two's-complement decimal `bytes` + `scale` → a plain decimal string with trailing
/// fractional zeros trimmed (mirrors the vendored reader's `format_decimal_with_scale`).
fn format_decimal_bytes_with_scale(bytes: &[u8], scale: i64) -> String {
    let big_int = BigInt::from_signed_bytes_be(bytes);
    let mut s = BigDecimal::new(big_int, scale).to_plain_string();
    if scale > 0 && s.contains('.') {
        s = s.trim_end_matches('0').trim_end_matches('.').to_string();
    }
    s
}

// ---------------------------------------------------------------------------
// Leaf conversions: raw avro decimal bytes -> streamling number types.
// ---------------------------------------------------------------------------

fn as_binary_iter(src: &ArrayRef) -> Result<Vec<Option<Vec<u8>>>> {
    if let Some(b) = src.as_any().downcast_ref::<BinaryArray>() {
        Ok((0..b.len())
            .map(|i| (!b.is_null(i)).then(|| b.value(i).to_vec()))
            .collect())
    } else if let Some(b) = src.as_any().downcast_ref::<LargeBinaryArray>() {
        Ok((0..b.len())
            .map(|i| (!b.is_null(i)).then(|| b.value(i).to_vec()))
            .collect())
    } else if let Some(b) = src.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        // A high-precision decimal whose underlying avro type is `fixed(n)` (not `bytes`) decodes
        // as FixedSizeBinary(n) after the logicalType strip. The wire bytes are the same
        // big-endian two's-complement payload, so reinterpret them identically.
        Ok((0..b.len())
            .map(|i| (!b.is_null(i)).then(|| b.value(i).to_vec()))
            .collect())
    } else {
        Err(DataFusionError::Internal(format!(
            "arrow-avro: expected Binary for high-precision decimal column, got {:?}",
            src.data_type()
        )))
    }
}

/// Reinterpret raw avro decimal bytes (two's-complement big-endian, unscaled) as a
/// `streamling.decimal_arb` column: each value becomes the canonical `(sign, magnitude)` byte
/// payload at the field's declared scale, stored in a `LargeBinaryArray`. This is the decimal_arb
/// successor to the retired u256/i256 `FixedSizeBinary(32)` reinterpretation — wide blockchain
/// integers (avro decimal precision 77–100) now land losslessly as decimal_arb. Mirrors the avro
/// writer's byte handling (`BigInt::from_signed_bytes_be` → `from_bigint_and_scale`).
fn binary_to_decimal_arb(src: &ArrayRef, target: &Field) -> Result<ArrayRef> {
    let (_precision, scale) =
        DecimalArbType::precision_scale_from_field(target).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "arrow-avro: target field '{}' is LargeBinary but carries no decimal_arb metadata",
                target.name()
            ))
        })?;
    let rows = as_binary_iter(src)?;
    let mut builder = LargeBinaryBuilder::with_capacity(rows.len(), 0);
    for row in &rows {
        match row {
            None => builder.append_null(),
            Some(bytes) => {
                let bigint = BigInt::from_signed_bytes_be(bytes);
                let value = DecimalArbValue::from_bigint_and_scale(bigint, scale as i64);
                builder.append_value(value.to_canonical_bytes_at_scale(scale));
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn binary_or_passthrough_decimal128(src: &ArrayRef, p: u8, s: i8) -> Result<ArrayRef> {
    let dt = DataType::Decimal128(p, s);
    match src.data_type() {
        // FixedSizeBinary: a stripped high-precision decimal whose underlying avro type was
        // `fixed(n)` — same big-endian two's-complement payload as the `bytes` case.
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            let rows = as_binary_iter(src)?;
            let mut vals: Vec<Option<i128>> = Vec::with_capacity(rows.len());
            for b in &rows {
                vals.push(match b {
                    Some(bytes) => Some(be_bytes_to_i128(bytes)?),
                    None => None,
                });
            }
            let arr: PrimitiveArray<Decimal128Type> = vals.into_iter().collect();
            Ok(Arc::new(arr.with_data_type(dt)))
        }
        DataType::Decimal128(_, _) => {
            let a = src
                .as_any()
                .downcast_ref::<PrimitiveArray<Decimal128Type>>()
                .expect("Decimal128 downcast")
                .clone()
                .with_data_type(dt);
            Ok(Arc::new(a))
        }
        // arrow-avro decodes an avro decimal with precision in (38, 76] as `Decimal256`. A
        // target of `Decimal128(p, s)` for such a source is a reader/writer precision
        // mismatch: `convert_avro_schema_to_arrow` routes every decimal — nested ones
        // included — by precision (≤38 Decimal128, ≤76 Decimal256, >76 decimal_arb), so a
        // self-consistent schema never reaches this arm. arrow's `Decimal256 -> Decimal128`
        // cast rejects `p > 38`, whereas the vendored reader built `Decimal128(p,s)` directly
        // from the unscaled i128 via `with_data_type` (no precision validation). Match the
        // vendored behavior: reinterpret each value's low 128 bits and stamp the target type
        // unvalidated.
        DataType::Decimal256(_, _) => {
            let a = src
                .as_any()
                .downcast_ref::<PrimitiveArray<Decimal256Type>>()
                .expect("Decimal256 downcast");
            let mut vals: Vec<Option<i128>> = Vec::with_capacity(a.len());
            for i in 0..a.len() {
                vals.push(if a.is_null(i) {
                    None
                } else {
                    // Only the low 16 bytes are passed, so this never trips the
                    // width check — it reinterprets, matching the vendored reader.
                    let be = a.value(i).to_be_bytes();
                    Some(be_bytes_to_i128(&be[16..])?)
                });
            }
            let arr: PrimitiveArray<Decimal128Type> = vals.into_iter().collect();
            Ok(Arc::new(arr.with_data_type(dt)))
        }
        _ => cast(src, &dt).map_err(arrow_err),
    }
}

fn binary_or_passthrough_decimal256(src: &ArrayRef, p: u8, s: i8) -> Result<ArrayRef> {
    let dt = DataType::Decimal256(p, s);
    match src.data_type() {
        // FixedSizeBinary: a stripped high-precision decimal whose underlying avro type was
        // `fixed(n)` — same big-endian two's-complement payload as the `bytes` case.
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            let rows = as_binary_iter(src)?;
            let mut vals: Vec<Option<i256>> = Vec::with_capacity(rows.len());
            for b in &rows {
                vals.push(match b {
                    Some(bytes) => Some(be_bytes_to_i256(bytes)?),
                    None => None,
                });
            }
            let arr: PrimitiveArray<Decimal256Type> = vals.into_iter().collect();
            Ok(Arc::new(arr.with_data_type(dt)))
        }
        DataType::Decimal256(_, _) => {
            let a = src
                .as_any()
                .downcast_ref::<PrimitiveArray<Decimal256Type>>()
                .expect("Decimal256 downcast")
                .clone()
                .with_data_type(dt);
            Ok(Arc::new(a))
        }
        _ => cast(src, &dt).map_err(arrow_err),
    }
}

/// Returns an error if `bytes` (big-endian two's-complement) needs more than
/// `width` bytes to represent — i.e. the bytes above the low `width` aren't pure
/// sign-extension, so truncating to `width` would silently corrupt the value.
fn check_fits_width(bytes: &[u8], width: usize, target: &str) -> Result<()> {
    if bytes.len() <= width {
        return Ok(());
    }
    let negative = !bytes.is_empty() && (bytes[0] & 0x80) != 0;
    let fill = if negative { 0xFFu8 } else { 0x00 };
    let (high, low) = bytes.split_at(bytes.len() - width);
    // Pure sign-extension above the low `width` bytes, AND the sign bit of the
    // retained high byte must already carry the sign.
    let sign_carried = !low.is_empty() && ((low[0] & 0x80 != 0) == negative);
    if !high.iter().all(|&b| b == fill) || !sign_carried {
        return Err(DataFusionError::Internal(format!(
            "avro decimal value does not fit {target} (needs > {} bits): {} bytes",
            width * 8,
            bytes.len()
        )));
    }
    Ok(())
}

/// Big-endian two's-complement avro decimal bytes → sign-extended `i128`. Errors
/// (rather than silently truncating) when the value needs more than 128 bits —
/// callers route >38-digit decimals to Decimal256/decimal_arb instead.
fn be_bytes_to_i128(bytes: &[u8]) -> Result<i128> {
    check_fits_width(bytes, 16, "Decimal128")?;
    let negative = !bytes.is_empty() && (bytes[0] & 0x80) != 0;
    let fill = if negative { 0xFFu8 } else { 0x00 };
    let mut ext = [fill; 16];
    let n = bytes.len().min(16);
    ext[16 - n..].copy_from_slice(&bytes[bytes.len() - n..]);
    Ok(i128::from_be_bytes(ext))
}

/// Big-endian two's-complement avro decimal bytes → sign-extended `i256`. Errors
/// (rather than silently truncating) when the value needs more than 256 bits.
fn be_bytes_to_i256(bytes: &[u8]) -> Result<i256> {
    check_fits_width(bytes, 32, "Decimal256")?;
    let negative = !bytes.is_empty() && (bytes[0] & 0x80) != 0;
    let fill = if negative { 0xFFu8 } else { 0x00 };
    let mut ext = [fill; 32];
    let n = bytes.len().min(32);
    ext[32 - n..].copy_from_slice(&bytes[bytes.len() - n..]);
    Ok(i256::from_be_bytes(ext))
}

// ---------------------------------------------------------------------------
// ConfluentAvroDecoder: the reusable decode core the Kafka source plugs into.
// ---------------------------------------------------------------------------

/// A Confluent-framed avro → Arrow decoder built on arrow-avro, producing batches whose schema
/// matches streamling's vendored `convert_avro_schema_to_arrow` mapping.
///
/// Writer schemas are registered by their Confluent registry id (high-precision `decimal`
/// logicalTypes are stripped before registration so arrow-avro can decode them — see
/// [`rewrite_writer_schema`]). An optional reader schema drives arrow-avro's schema resolution and
/// supplies the target Arrow schema; when no reader schema is set, the target is derived from the
/// first registered writer schema.
///
/// A single arrow-avro `Decoder` cannot accumulate rows from more than one writer schema into one
/// batch (mixing writer ids silently drops rows). So when the incoming writer id changes, we
/// finalize the current arrow `Decoder` into a per-generation batch (coerced to the target schema)
/// and rebuild; [`flush`](Self::flush) concatenates all generations. Heterogeneous-writer batches
/// (the Confluent schema-evolution case) are therefore handled transparently.
pub struct ConfluentAvroDecoder {
    store: SchemaStore,
    reader_schema_json: Option<String>,
    target_schema: Option<SchemaRef>,
    /// The Avro schema `target_schema` was derived from (the reader, else the first writer),
    /// before wide decimals were stripped: every writer's wide-decimal scales are checked against
    /// it (see [`check_wide_decimal_scales`]).
    target_avro: Option<Json>,
    /// When a writer schema's root is a `["null", record]`-style union (the Debezium/Confluent
    /// convention), arrow-avro can't build a decoder for the union root, so we register the
    /// unwrapped record and strip the leading union-branch varint from each body. This maps each
    /// union-rooted writer id to its record-branch index (what the wire prefix must equal).
    /// Keyed per writer id because a single subject can carry writer schemas with differing root
    /// framing (union-wrapped vs plain) across schema evolution; a global index would apply the
    /// last-registered framing to every id and corrupt the others.
    union_record_indices: HashMap<u32, i64>,
    /// The writer id the live `decoder` is currently accumulating (its "generation"). `None` when
    /// no decoder is live (start, or just after a flush). Invariant: `active_writer_id.is_some()`
    /// iff a decoder exists and is bound to that single writer schema.
    active_writer_id: Option<u32>,
    /// Finalized per-generation batches (each from a single writer schema, coerced to the target),
    /// concatenated by `flush`.
    pending: Vec<RecordBatch>,
    decoder: Option<Decoder>,
    /// The reader record's Avro full name (set by `with_reader_schema`), used to detect a writer
    /// whose top-level record name differs from the reader's.
    reader_full_name: Option<String>,
    /// Full names of registered writer records that differ from the reader's. These are injected as
    /// aliases on the reader schema before building the arrow-avro decoder: arrow-avro performs
    /// spec-strict record-name resolution and rejects a writer/reader name mismatch, whereas the
    /// vendored reader matched fields positionally and ignored the record name. Producers that
    /// rename the top-level record (e.g. a transform / schema-compat output named differently from
    /// the topic's writer schema) are common, so we preserve the old lenient behavior via aliases.
    ///
    /// LIMITATION: only the *top-level* record name is aliased. arrow-avro also name-checks every
    /// *nested* named type (`resolve_records`/`resolve_enums`/`resolve_fixed`) using that type's own
    /// aliases, so a differing NESTED record/enum/fixed name still errors. And the alias can't
    /// express a bare (namespace-less) writer name under a namespaced reader — arrow-avro re-qualifies
    /// a bare alias with the reader's namespace. Neither case occurs for today's namespace-less,
    /// top-level-renamed schemas. Tracked in STRM-6359.
    writer_aliases: BTreeSet<String>,
    /// Whether to drive arrow-avro's writer→reader schema *resolution* with the reader schema. When
    /// `false` (the pipeline set `skip_schema_resolution`), the decoder is built with only the writer
    /// schema store, so arrow-avro decodes each message against its own writer schema with no
    /// resolution — no field reordering, default-filling, or name-matching. The decoded batch is
    /// still coerced to `target_schema` (by field name) afterward. This mirrors the vendored path,
    /// where `skip_schema_resolution` fed the raw writer value straight to the converter.
    resolve_against_reader: bool,
    /// Max rows per arrow-avro generation; `None` keeps arrow-avro's default (1024). A full
    /// decoder consumes nothing, so `decode` errors instead of dropping the frame.
    batch_size: Option<usize>,
}

/// Strip high-precision decimals, then if the root is a union, unwrap it to its record branch.
/// Returns the rewritten record-root JSON (for arrow-avro) and the record branch's union index
/// (so the wire union prefix can be stripped on decode), or `None` if the root wasn't a union.
fn prepare_arrow_avro_schema(json: &str) -> Result<(String, Option<i64>)> {
    let mut root: Json =
        serde_json::from_str(json).map_err(|e| DataFusionError::External(Box::new(e)))?;
    strip_high_precision_decimals(&mut root);
    if let Json::Array(variants) = &root {
        let idx = variants
            .iter()
            .position(|v| v.get("type").and_then(Json::as_str) == Some("record"))
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "top-level avro union has no record branch (unsupported)".into(),
                )
            })?;
        let record_json = serde_json::to_string(&variants[idx])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        return Ok((record_json, Some(idx as i64)));
    }
    let record_json =
        serde_json::to_string(&root).map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok((record_json, None))
}

/// The Avro full name (`namespace.name`, or bare `name`) of a record-root schema JSON. Returns
/// `None` if the JSON isn't an object with a string `name`. A `name` that already contains a dot is
/// itself a full name (the namespace attribute is ignored), matching arrow-avro's `make_full_name`.
fn record_full_name(record_json: &str) -> Option<String> {
    let v: Json = serde_json::from_str(record_json).ok()?;
    let name = v.get("name")?.as_str()?;
    if name.contains('.') {
        return Some(name.to_string());
    }
    match v.get("namespace").and_then(Json::as_str) {
        Some(ns) if !ns.is_empty() => Some(format!("{ns}.{name}")),
        _ => Some(name.to_string()),
    }
}

/// Decode a zigzag avro `long` from the front of `buf`; returns `(value, bytes_consumed)`.
fn read_avro_long(buf: &[u8]) -> Result<(i64, usize)> {
    let mut value: u64 = 0;
    let mut shift = 0u32;
    let mut i = 0usize;
    loop {
        let b = *buf
            .get(i)
            .ok_or_else(|| DataFusionError::Internal("truncated avro long".into()))?;
        value |= ((b & 0x7F) as u64) << shift;
        i += 1;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err(DataFusionError::Internal("avro long overflow".into()));
        }
    }
    let decoded = ((value >> 1) as i64) ^ -((value & 1) as i64);
    Ok((decoded, i))
}

impl Default for ConfluentAvroDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ConfluentAvroDecoder {
    pub fn new() -> Self {
        Self {
            store: SchemaStore::new_with_type(FingerprintAlgorithm::Id),
            reader_schema_json: None,
            target_schema: None,
            target_avro: None,
            union_record_indices: HashMap::new(),
            active_writer_id: None,
            pending: Vec::new(),
            decoder: None,
            reader_full_name: None,
            writer_aliases: BTreeSet::new(),
            resolve_against_reader: true,
            batch_size: None,
        }
    }

    /// Enable or disable arrow-avro writer→reader schema resolution (default: enabled). Pass `false`
    /// to honor a pipeline's `skip_schema_resolution`: the decoder then decodes each message against
    /// its writer schema with no resolution, and the batch is coerced to the target by field name.
    pub fn with_schema_resolution(mut self, enabled: bool) -> Self {
        self.resolve_against_reader = enabled;
        self.decoder = None;
        self
    }

    /// Cap rows per arrow-avro generation (default: arrow-avro's 1024). Set it to the most rows
    /// the caller feeds between flushes: past the cap, `decode` errors rather than dropping rows.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = Some(batch_size);
        self.decoder = None;
        self
    }

    /// Set the reader schema (the topic's current schema): its rewritten form drives arrow-avro's
    /// schema resolution, and `convert_avro_schema_to_arrow` of it is the target the decoded
    /// batches are coerced to.
    pub fn with_reader_schema(mut self, reader: &ApacheAvroSchema) -> Result<Self> {
        let reader_json =
            serde_json::to_string(reader).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let (record_json, _) = prepare_arrow_avro_schema(&reader_json)?;
        self.reader_full_name = record_full_name(&record_json);
        self.reader_schema_json = Some(record_json);
        self.target_schema = Some(convert_avro_schema_to_arrow(reader.clone()));
        self.target_avro = Some(
            serde_json::from_str(&reader_json)
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
        );
        self.decoder = None;
        Ok(self)
    }

    /// Register a writer schema under its Confluent registry id (high-precision decimals stripped).
    /// If no target schema has been established yet, it is derived from this writer schema.
    pub fn register_writer_schema(&mut self, id: u32, writer_json: &str) -> Result<()> {
        let (record_json, union_idx) = prepare_arrow_avro_schema(writer_json)?;
        let writer: Json = serde_json::from_str(writer_json)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        match &self.target_avro {
            Some(target) => check_wide_decimal_scales(&writer, target, "")
                .map_err(|e| DataFusionError::Plan(format!("Avro writer schema {id}: {e}")))?,
            None => {
                let parsed = ApacheAvroSchema::parse_str(writer_json)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                self.target_schema = Some(convert_avro_schema_to_arrow(parsed));
                self.target_avro = Some(writer);
            }
        }
        // If this writer's top-level record name differs from the reader's, remember it so the
        // reader schema can claim it as an alias when the decoder is (re)built — otherwise
        // arrow-avro's spec-strict name resolution rejects the mismatch (see `writer_aliases`).
        if let (Some(reader_name), Some(writer_name)) =
            (&self.reader_full_name, record_full_name(&record_json))
            && &writer_name != reader_name
        {
            self.writer_aliases.insert(writer_name);
        }
        // Record this writer id's root framing so `decode` can strip the union-branch prefix from
        // its bodies. Keyed per id: a later registration of a differently-framed writer must not
        // change how earlier ids are decoded.
        match union_idx {
            Some(idx) => {
                self.union_record_indices.insert(id, idx);
            }
            None => {
                self.union_record_indices.remove(&id);
            }
        }
        self.store
            .set(Fingerprint::Id(id), AvroSchema::new(record_json))
            .map_err(arrow_err)?;
        // Do NOT drop the live decoder here: it may be mid-generation for a *different* writer id
        // with buffered rows that would be lost. `decode` rebuilds (from this updated store) when
        // the active writer id actually changes.
        Ok(())
    }

    /// Whether a writer schema with this id is already registered.
    pub fn has_writer_schema(&self, id: u32) -> bool {
        self.store.lookup(&Fingerprint::Id(id)).is_some()
    }

    /// The target Arrow schema decoded batches are coerced to (reader-derived, or first writer).
    pub fn target_schema(&self) -> Option<&SchemaRef> {
        self.target_schema.as_ref()
    }

    /// The reader schema JSON with any differing writer record names merged into its top-level
    /// `aliases`, so arrow-avro's record-name resolution accepts those writers. Returns the reader
    /// JSON unchanged when there are no such writers (the common same-name case).
    fn reader_json_with_aliases(&self) -> Result<Option<String>> {
        let Some(base) = &self.reader_schema_json else {
            return Ok(None);
        };
        if self.writer_aliases.is_empty() {
            return Ok(Some(base.clone()));
        }
        let mut v: Json =
            serde_json::from_str(base).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let Some(obj) = v.as_object_mut() else {
            return Ok(Some(base.clone()));
        };
        let mut aliases: Vec<Json> = obj
            .get("aliases")
            .and_then(Json::as_array)
            .cloned()
            .unwrap_or_default();
        let existing: BTreeSet<String> = aliases
            .iter()
            .filter_map(Json::as_str)
            .map(str::to_string)
            .collect();
        for name in &self.writer_aliases {
            if !existing.contains(name) {
                aliases.push(Json::String(name.clone()));
            }
        }
        obj.insert("aliases".to_string(), Json::Array(aliases));
        Ok(Some(
            serde_json::to_string(&v).map_err(|e| DataFusionError::External(Box::new(e)))?,
        ))
    }

    fn ensure_decoder(&mut self) -> Result<&mut Decoder> {
        if self.decoder.is_none() {
            let mut builder = ReaderBuilder::new().with_writer_schema_store(self.store.clone());
            if let Some(n) = self.batch_size {
                builder = builder.with_batch_size(n);
            }
            // When resolution is disabled (`skip_schema_resolution`), don't set a reader schema:
            // arrow-avro then decodes each message against its own writer schema with no resolution.
            // The batch is still coerced to `target_schema` (by name) in `flush_inner`.
            if self.resolve_against_reader
                && let Some(js) = self.reader_json_with_aliases()?
            {
                builder = builder.with_reader_schema(AvroSchema::new(js));
            }
            self.decoder = Some(builder.build_decoder().map_err(arrow_err)?);
        }
        Ok(self
            .decoder
            .as_mut()
            .expect("decoder is Some: built just above when it was None"))
    }

    /// Decode one Confluent-framed message: `0x00` + 4-byte big-endian schema id + avro body.
    pub fn decode(&mut self, framed: &[u8]) -> Result<usize> {
        if framed.len() < 5 {
            return Err(DataFusionError::Internal(
                "Confluent frame shorter than 5 bytes".into(),
            ));
        }
        // Confluent wire format: 0x00 magic + 4-byte big-endian schema id. The Kafka source already
        // checks this, but validating here keeps `decode` correct as a standalone unit.
        if framed[0] != 0x00 {
            return Err(DataFusionError::Internal(format!(
                "Confluent frame missing 0x00 magic byte (first byte {:#04x})",
                framed[0]
            )));
        }
        let id = u32::from_be_bytes([framed[1], framed[2], framed[3], framed[4]]);

        // A single arrow-avro Decoder can't mix writer schemas in one batch. When the writer id
        // changes, finalize the current generation and rebuild for the new schema.
        if let Some(active) = self.active_writer_id
            && active != id
        {
            if let Some(b) = self.flush_inner()? {
                self.pending.push(b);
            }
            self.decoder = None;
        }
        self.active_writer_id = Some(id);

        // For union-rooted writer schemas, strip the leading union-branch varint so the body lines
        // up with the unwrapped record schema registered in the store. Looked up per writer id so
        // mixed union/plain framings in one subject each decode correctly.
        let reframed: Vec<u8>;
        let frame: &[u8] = if let Some(&record_index) = self.union_record_indices.get(&id) {
            let body = &framed[5..];
            let (branch, consumed) = read_avro_long(body)?;
            if branch != record_index {
                return Err(DataFusionError::Internal(format!(
                    "top-level avro union branch {branch} is not the record branch {record_index} \
                     (top-level null / non-record values are unsupported)"
                )));
            }
            let mut buf = Vec::with_capacity(framed.len() - consumed);
            buf.extend_from_slice(&framed[..5]);
            buf.extend_from_slice(&body[consumed..]);
            reframed = buf;
            &reframed
        } else {
            framed
        };

        let decoder = self.ensure_decoder()?;
        let consumed = decoder
            .decode(frame)
            .map_err(|e| DataFusionError::Internal(format!("arrow-avro decode failed: {e}")))?;
        // One frame is exactly one record. arrow-avro consumes nothing once its batch is full and
        // stops short on a truncated body; either way the rest of this message would be lost.
        if consumed != frame.len() {
            return Err(DataFusionError::Internal(format!(
                "arrow-avro consumed {consumed} of {} bytes for schema id {id} (decoder full: {})",
                frame.len(),
                decoder.batch_is_full()
            )));
        }
        Ok(consumed)
    }

    /// Flush the live arrow `Decoder` (if any) into a target-coerced batch. Does not touch the
    /// `pending` generations or the active-id/decoder bookkeeping.
    fn flush_inner(&mut self) -> Result<Option<RecordBatch>> {
        if self.decoder.is_none() {
            return Ok(None);
        }
        let target = self.target_schema.clone().ok_or_else(|| {
            DataFusionError::Internal("ConfluentAvroDecoder: no schema set".into())
        })?;
        let batch = self
            .decoder
            .as_mut()
            .expect("decoder is Some: guarded by the is_none() early return above")
            .flush()
            .map_err(|e| DataFusionError::Internal(format!("arrow-avro flush failed: {e}")))?;
        match batch {
            Some(b) => Ok(Some(coerce_batch_to_target(&b, &target)?)),
            None => Ok(None),
        }
    }

    /// Flush all accumulated rows into a single `RecordBatch` coerced to the target Arrow schema,
    /// concatenating across writer-schema generations. Resets the decoder so the next batch starts
    /// fresh (registered schemas in the store are retained).
    pub fn flush(&mut self) -> Result<Option<RecordBatch>> {
        let target = self.target_schema.clone().ok_or_else(|| {
            DataFusionError::Internal("ConfluentAvroDecoder: no schema set".into())
        })?;
        if let Some(b) = self.flush_inner()? {
            self.pending.push(b);
        }
        self.decoder = None;
        self.active_writer_id = None;
        let batches = std::mem::take(&mut self.pending);
        match batches.len() {
            0 => Ok(None),
            1 => Ok(Some(
                batches
                    .into_iter()
                    .next()
                    .expect("batches.len() == 1 in this match arm"),
            )),
            _ => Ok(Some(concat_batches(&target, &batches).map_err(arrow_err)?)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::{Record, Value};
    use apache_avro::{Decimal, Schema as AvroWriterSchema, to_avro_datum};
    use arrow_avro::schema::{AvroSchema as ArrowAvroSchema, Fingerprint, SchemaStore};

    const DECIMAL_SCHEMA: &str = r#"{"type":"record","name":"R","fields":[{"name":"v","type":{"type":"bytes","logicalType":"decimal","precision":100,"scale":0}}]}"#;

    // record with an array of records carrying a nested high-precision decimal (the traces shape).
    const NESTED_SCHEMA: &str = r#"{"type":"record","name":"R","fields":[
        {"name":"top","type":{"type":"bytes","logicalType":"decimal","precision":100,"scale":0}},
        {"name":"xfers","type":["null",{"type":"array","items":["null",{"type":"record","name":"X","fields":[
            {"name":"who","type":["null","string"],"default":null},
            {"name":"amt","type":["null",{"type":"bytes","logicalType":"decimal","precision":100,"scale":0}],"default":null}
        ]}]}],"default":null}
    ]}"#;

    #[test]
    fn rewrite_strips_high_precision_decimal_recursively() {
        let json = rewrite_writer_schema(NESTED_SCHEMA).unwrap();
        assert!(
            !json.contains("decimal"),
            "decimal logicalType not fully stripped: {json}"
        );
        // The nested bytes type survives.
        assert!(json.contains("bytes"));
    }

    #[test]
    fn end_to_end_wide_decimal_decode_via_arrow_avro() {
        let mut payload = [0u8; 32];
        payload[0] = 0x12;
        payload[1] = 0x34;
        payload[30] = 0xAB;
        payload[31] = 0xCD;

        let decimal_schema = AvroWriterSchema::parse_str(DECIMAL_SCHEMA).unwrap();
        let mut rec = Record::new(&decimal_schema).unwrap();
        rec.put("v", Value::Decimal(Decimal::from(payload.to_vec())));
        let body = to_avro_datum(&decimal_schema, rec).unwrap();

        let rewritten_json = rewrite_writer_schema(DECIMAL_SCHEMA).unwrap();
        let mut store = SchemaStore::new();
        let fp = store
            .register(ArrowAvroSchema::new(rewritten_json))
            .unwrap();
        let rabin = match fp {
            Fingerprint::Rabin(r) => r,
            other => panic!("unexpected fingerprint: {other:?}"),
        };
        let mut framed = vec![0xC3, 0x01];
        framed.extend_from_slice(&rabin.to_le_bytes());
        framed.extend_from_slice(&body);

        let mut decoder = ReaderBuilder::new()
            .with_writer_schema_store(store)
            .build_decoder()
            .unwrap();
        decoder.decode(&framed).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");

        let target = convert_avro_schema_to_arrow(decimal_schema);
        let batch = coerce_batch_to_target(&batch, &target).unwrap();

        let field = batch.schema().field(0).clone();
        assert!(
            DecimalArbType::is_decimal_arb_field(&field),
            "field not tagged decimal_arb: {field:?}"
        );
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("decimal_arb storage is LargeBinary");
        // The wide value round-trips losslessly: canonical bytes at scale 0 == the big-endian
        // unsigned integer carried on the wire.
        let decoded = DecimalArbValue::from_canonical_bytes_at_scale(col.value(0), 0).unwrap();
        let expected =
            DecimalArbValue::from_bigint_and_scale(BigInt::from_signed_bytes_be(&payload), 0);
        assert_eq!(decoded, expected, "wide decimal round-trip");
    }

    #[test]
    fn confluent_decoder_wide_decimal_end_to_end() {
        let mut payload = [0u8; 32];
        payload[0] = 0x12;
        payload[15] = 0x55;
        payload[31] = 0xBB;

        let decimal_schema = AvroWriterSchema::parse_str(DECIMAL_SCHEMA).unwrap();
        let mut rec = Record::new(&decimal_schema).unwrap();
        rec.put("v", Value::Decimal(Decimal::from(payload.to_vec())));
        let body = to_avro_datum(&decimal_schema, rec).unwrap();

        let schema_id: u32 = 42;
        let mut decoder = ConfluentAvroDecoder::new();
        decoder
            .register_writer_schema(schema_id, DECIMAL_SCHEMA)
            .unwrap();

        let mut framed = vec![0x00];
        framed.extend_from_slice(&schema_id.to_be_bytes());
        framed.extend_from_slice(&body);

        decoder.decode(&framed).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");

        assert!(DecimalArbType::is_decimal_arb_field(
            &batch.schema().field(0).clone()
        ));
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("decimal_arb storage is LargeBinary");
        let decoded = DecimalArbValue::from_canonical_bytes_at_scale(col.value(0), 0).unwrap();
        let expected =
            DecimalArbValue::from_bigint_and_scale(BigInt::from_signed_bytes_be(&payload), 0);
        assert_eq!(
            decoded, expected,
            "wide decimal round-trips through Confluent decode"
        );
    }

    #[test]
    fn nested_wide_decimal_decodes_to_list_struct_decimal_arb() {
        // top-level wide value + an array with one transfer whose nested `amt`
        // (avro decimal precision 100) exceeds 2^128. The nested decimal must
        // route to streamling.decimal_arb and round-trip losslessly — the old
        // path mapped it to Decimal128(100,0) and truncated to the low 128 bits.
        let mut top = [0u8; 32];
        top[31] = 0x07;

        // 2^130 = 1361129467683753853853498429727072845824 — needs 131 bits, so
        // its low-128-bit truncation is 0. A regression here would read it as 0.
        let amt_decimal = "1361129467683753853853498429727072845824";
        let amt_bigint = BigInt::parse_bytes(amt_decimal.as_bytes(), 10).unwrap();
        let amt_be = amt_bigint.to_signed_bytes_be();
        assert!(amt_be.len() > 16, "test value must exceed 128 bits");

        let schema = AvroWriterSchema::parse_str(NESTED_SCHEMA).unwrap();
        let mut rec = Record::new(&schema).unwrap();
        rec.put("top", Value::Decimal(Decimal::from(top.to_vec())));
        // xfers = [ {who: "alice", amt: 2^130} ]
        let inner = Value::Record(vec![
            (
                "who".to_string(),
                Value::Union(1, Box::new(Value::String("alice".into()))),
            ),
            (
                "amt".to_string(),
                Value::Union(1, Box::new(Value::Decimal(Decimal::from(amt_be)))),
            ),
        ]);
        rec.put(
            "xfers",
            Value::Union(
                1,
                Box::new(Value::Array(vec![Value::Union(1, Box::new(inner))])),
            ),
        );
        let body = to_avro_datum(&schema, rec).unwrap();

        let schema_id: u32 = 7;
        let mut decoder = ConfluentAvroDecoder::new();
        decoder
            .register_writer_schema(schema_id, NESTED_SCHEMA)
            .unwrap();
        let mut framed = vec![0x00];
        framed.extend_from_slice(&schema_id.to_be_bytes());
        framed.extend_from_slice(&body);
        decoder.decode(&framed).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");

        // top-level field is a wide decimal → streamling.decimal_arb
        assert!(DecimalArbType::is_decimal_arb_field(
            &batch.schema().field(0).clone()
        ));
        let top_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("decimal_arb storage is LargeBinary");
        let top_val = DecimalArbValue::from_canonical_bytes_at_scale(top_col.value(0), 0).unwrap();
        assert_eq!(top_val.to_canonical_string(), "7", "top-level value == 7");

        // xfers is List<Struct{who: Utf8, amt: streamling.decimal_arb}>
        let xfers = batch.schema().field(1).clone();
        let DataType::List(elem) = xfers.data_type() else {
            panic!("xfers not a List: {:?}", xfers.data_type());
        };
        let DataType::Struct(fields) = elem.data_type() else {
            panic!("element not a Struct: {:?}", elem.data_type());
        };
        let amt = fields.iter().find(|f| f.name() == "amt").unwrap();
        assert!(
            DecimalArbType::is_decimal_arb_field(amt),
            "nested wide decimal must be decimal_arb, got {:?}",
            amt.data_type()
        );

        // verify the nested decimal value round-trips as 2^130 (no truncation).
        let list = batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let st = list
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let amt_col = st
            .column_by_name("amt")
            .unwrap()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("nested decimal_arb storage is LargeBinary");
        let amt_val = DecimalArbValue::from_canonical_bytes_at_scale(amt_col.value(0), 0).unwrap();
        assert_eq!(
            amt_val.to_canonical_string(),
            amt_decimal,
            "nested wide decimal round-trips losslessly (no 128-bit truncation)"
        );
    }

    // Backward-compatible schema evolution (mirrors e2e test_schema_evolution_new_field_with_default):
    // rows written with v1 {id,data} and v2 {id,data,version=default 1}, both resolved to the v2
    // reader, decoded by ONE ConfluentAvroDecoder into one batch.
    const EVOLVE_V1: &str = r#"{"type":"record","name":"TestRecord","fields":[{"name":"id","type":"long"},{"name":"data","type":"string"}]}"#;
    const EVOLVE_V2: &str = r#"{"type":"record","name":"TestRecord","fields":[{"name":"id","type":"long"},{"name":"data","type":"string"},{"name":"version","type":"int","default":1}]}"#;

    fn confluent_frame(id: u32, body: &[u8]) -> Vec<u8> {
        let mut f = vec![0x00];
        f.extend_from_slice(&id.to_be_bytes());
        f.extend_from_slice(body);
        f
    }

    // A wide decimal is decoded at the target's scale (its logicalType is stripped before
    // arrow-avro sees it), so a writer whose scale differs would shift every value by a power of
    // ten. Registration must refuse it, at any depth, with or without a reader schema.
    #[test]
    fn wide_decimal_scale_drift_is_refused_at_registration() {
        let schema = |scale: u32| {
            format!(
                r#"{{"type":"record","name":"R","fields":[{{"name":"m","type":{{"type":"map","values":{{"type":"array","items":["null",{{"type":"bytes","logicalType":"decimal","precision":78,"scale":{scale}}}]}}}}}}]}}"#
            )
        };
        let reader = AvroWriterSchema::parse_str(&schema(2)).unwrap();
        let mut with_reader = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap();
        with_reader.register_writer_schema(1, &schema(2)).unwrap();
        let err = with_reader
            .register_writer_schema(2, &schema(0))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("m{}[]") && err.contains("scale 0") && err.contains("scale 2"),
            "{err}"
        );

        let mut writer_only = ConfluentAvroDecoder::new();
        writer_only.register_writer_schema(1, &schema(2)).unwrap();
        assert!(writer_only.register_writer_schema(2, &schema(0)).is_err());

        // Narrow decimals resolve inside arrow-avro, which checks them itself.
        let narrow = |scale: u32| {
            format!(
                r#"{{"type":"record","name":"R","fields":[{{"name":"d","type":{{"type":"bytes","logicalType":"decimal","precision":20,"scale":{scale}}}}}]}}"#
            )
        };
        let mut narrow_only = ConfluentAvroDecoder::new();
        narrow_only.register_writer_schema(1, &narrow(2)).unwrap();
        narrow_only.register_writer_schema(2, &narrow(0)).unwrap();
    }

    #[test]
    fn mixed_writer_schemas_resolve_to_reader_in_one_batch() {
        let v1 = AvroWriterSchema::parse_str(EVOLVE_V1).unwrap();
        let v2 = AvroWriterSchema::parse_str(EVOLVE_V2).unwrap();
        let reader = AvroWriterSchema::parse_str(EVOLVE_V2).unwrap();
        let (v1_id, v2_id): (u32, u32) = (1, 2);

        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap();
        decoder.register_writer_schema(v2_id, EVOLVE_V2).unwrap();
        decoder.register_writer_schema(v1_id, EVOLVE_V1).unwrap();

        // 3 rows with v1 (no `version`), then 3 rows with v2 (version=2).
        for i in 1..=3i64 {
            let mut rec = Record::new(&v1).unwrap();
            rec.put("id", Value::Long(i));
            rec.put("data", Value::String(format!("v1_{i}")));
            let body = to_avro_datum(&v1, rec).unwrap();
            decoder.decode(&confluent_frame(v1_id, &body)).unwrap();
        }
        for i in 4..=6i64 {
            let mut rec = Record::new(&v2).unwrap();
            rec.put("id", Value::Long(i));
            rec.put("data", Value::String(format!("v2_{i}")));
            rec.put("version", Value::Int(2));
            let body = to_avro_datum(&v2, rec).unwrap();
            decoder.decode(&confluent_frame(v2_id, &body)).unwrap();
        }

        let batch = decoder.flush().unwrap().expect("a batch");
        assert_eq!(batch.num_rows(), 6, "all 6 rows present");
        assert_eq!(batch.num_columns(), 3, "id, data, version");
        // every column must be the same length (regression: heterogeneous-writer desync)
        for c in batch.columns() {
            assert_eq!(c.len(), 6, "column length mismatch across writer schemas");
        }
    }

    // Regression: a producer whose top-level record name differs from the reader's. The vendored
    // reader matched fields positionally and ignored the record name; arrow-avro does spec-strict
    // name resolution and would otherwise fail with "Record name mismatch writer=..., reader=...".
    // We inject the writer name as a reader alias so resolution succeeds (and field-level schema
    // evolution still applies). Mirrors the production `arbitrum-one.raw.traces` failure.
    #[test]
    fn writer_record_name_differs_from_reader_decodes_via_alias() {
        // Same fields, different record names — a pure rename plus one added reader field (default).
        const WRITER: &str = r#"{"type":"record","name":"trace_arbitrums_after_evm_transfers","fields":[{"name":"id","type":"long"},{"name":"data","type":"string"}]}"#;
        const READER: &str = r#"{"type":"record","name":"ArbitrumTransfer","fields":[{"name":"id","type":"long"},{"name":"data","type":"string"},{"name":"version","type":"int","default":7}]}"#;
        let writer = AvroWriterSchema::parse_str(WRITER).unwrap();
        let reader = AvroWriterSchema::parse_str(READER).unwrap();
        let (writer_id, reader_id): (u32, u32) = (10, 20);

        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap();
        // Pre-register the reader's own schema (the same-id fast path), then the differently-named
        // writer fetched on first sight — exactly what the Kafka source does.
        decoder.register_writer_schema(reader_id, READER).unwrap();
        decoder.register_writer_schema(writer_id, WRITER).unwrap();

        for i in 1..=3i64 {
            let mut rec = Record::new(&writer).unwrap();
            rec.put("id", Value::Long(i));
            rec.put("data", Value::String(format!("row_{i}")));
            let body = to_avro_datum(&writer, rec).unwrap();
            decoder
                .decode(&confluent_frame(writer_id, &body))
                .expect("decode must not fail on a writer/reader record-name mismatch");
        }

        let batch = decoder.flush().unwrap().expect("a batch");
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 3, "id, data, version(default)");
        let versions = batch
            .column(batch.schema().index_of("version").unwrap())
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .expect("version is int32");
        // The reader-only field is filled from its default for every writer row.
        assert!(
            (0..3).all(|i| versions.value(i) == 7),
            "added reader field resolved to its default"
        );
    }

    // `with_schema_resolution(false)` (a pipeline's `skip_schema_resolution`) must decode each
    // message against its own writer schema with NO writer→reader resolution — so a reader-only
    // field is NOT default-filled (it comes through null after target coercion), unlike the default
    // resolving path. Mirrors the vendored `skip_schema_resolution` behavior.
    #[test]
    fn skip_schema_resolution_decodes_against_writer_and_skips_defaults() {
        // Reader has an extra nullable field with a NON-null default; the writer lacks it.
        const READER: &str = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"extra","type":["int","null"],"default":42}]}"#;
        const WRITER: &str =
            r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
        let reader = AvroWriterSchema::parse_str(READER).unwrap();
        let writer = AvroWriterSchema::parse_str(WRITER).unwrap();
        let (reader_id, writer_id): (u32, u32) = (1, 2);

        let encode = |id_val: i64| {
            let mut rec = Record::new(&writer).unwrap();
            rec.put("id", Value::Long(id_val));
            confluent_frame(writer_id, &to_avro_datum(&writer, rec).unwrap())
        };
        let extra_of = |rb: &RecordBatch| -> Arc<arrow::array::Int32Array> {
            Arc::new(
                rb.column(rb.schema().index_of("extra").unwrap())
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .expect("extra is int32")
                    .clone(),
            )
        };

        // Resolution ON (default): the missing `extra` is filled from its reader default (42).
        let mut resolving = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap();
        resolving.register_writer_schema(reader_id, READER).unwrap();
        resolving.register_writer_schema(writer_id, WRITER).unwrap();
        resolving.decode(&encode(1)).unwrap();
        let resolved = resolving.flush().unwrap().expect("batch");
        let re = extra_of(&resolved);
        assert!(
            !re.is_null(0) && re.value(0) == 42,
            "resolution fills the reader default"
        );

        // Resolution OFF (skip): decode against the writer schema; `extra` is absent → null, not
        // defaulted. `id` still decodes.
        let mut skipping = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap()
            .with_schema_resolution(false);
        skipping.register_writer_schema(reader_id, READER).unwrap();
        skipping.register_writer_schema(writer_id, WRITER).unwrap();
        skipping.decode(&encode(7)).unwrap();
        let skipped = skipping.flush().unwrap().expect("batch");
        assert!(
            extra_of(&skipped).is_null(0),
            "skip_schema_resolution must not fill reader defaults"
        );
        let id = skipped
            .column(skipped.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("id is int64");
        assert_eq!(id.value(0), 7, "writer field still decodes under skip");
    }

    // Equivalence check (#4): the vendored `Resolver::resolve` coerced avro numerics with
    // `NumCast::from`, which returns `None` (→ silent NULL) on overflow. That fallback was only
    // reachable if the target arrow type were *narrower* than the avro value — but the avro→arrow
    // mapping is width-preserving (int→Int32, long→Int64, float→Float32, double→Float64) and Avro
    // only permits *widening* promotion, so it never triggered. arrow-avro decodes each primitive to
    // its natural width identically. This asserts the reachable domain: boundary values round-trip
    // exactly, with no overflow, panic, or width change.
    #[test]
    fn numeric_boundaries_decode_exactly() {
        const SCHEMA: &str = r#"{"type":"record","name":"N","fields":[
            {"name":"i","type":"int"},{"name":"l","type":"long"},
            {"name":"f","type":"float"},{"name":"d","type":"double"}]}"#;
        let schema = AvroWriterSchema::parse_str(SCHEMA).unwrap();
        let id = 1u32;
        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&schema)
            .unwrap();
        decoder.register_writer_schema(id, SCHEMA).unwrap();
        let mut rec = Record::new(&schema).unwrap();
        rec.put("i", Value::Int(i32::MIN));
        rec.put("l", Value::Long(i64::MAX));
        rec.put("f", Value::Float(f32::MIN));
        rec.put("d", Value::Double(f64::MAX));
        decoder
            .decode(&confluent_frame(id, &to_avro_datum(&schema, rec).unwrap()))
            .unwrap();
        let b = decoder.flush().unwrap().expect("batch");
        let col = |name: &str| b.column(b.schema().index_of(name).unwrap()).clone();
        assert_eq!(
            col("i")
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap()
                .value(0),
            i32::MIN
        );
        assert_eq!(
            col("l")
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            i64::MAX
        );
        assert_eq!(
            col("f")
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .unwrap()
                .value(0),
            f32::MIN
        );
        assert_eq!(
            col("d")
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap()
                .value(0),
            f64::MAX
        );
    }

    // Equivalence check (#5): the decimal byte reinterpretation must match the vendored
    // `resolve_decimal(_256)` two's-complement handling exactly (the functions were extracted
    // from them). Locks in the concrete byte→value contract. The former `u256_be_bytes` /
    // `i256_be_bytes` assertions went away with the u256/i256 types; wide values
    // now reinterpret through `binary_to_decimal_arb`, covered below.
    #[test]
    fn decimal_byte_reinterpretation_is_twos_complement() {
        // i128 sign extension (Decimal128 nested path).
        assert_eq!(be_bytes_to_i128(&[0x01]).unwrap(), 1);
        assert_eq!(be_bytes_to_i128(&[0xFF]).unwrap(), -1);
        assert_eq!(be_bytes_to_i128(&[0x80]).unwrap(), -128);
        assert_eq!(be_bytes_to_i128(&[0x01, 0x00]).unwrap(), 256);
        // i256 sign extension (Decimal256 path).
        assert_eq!(be_bytes_to_i256(&[0x01]).unwrap(), i256::from_i128(1));
        assert_eq!(be_bytes_to_i256(&[0xFF]).unwrap(), i256::from_i128(-1));
        // Values wider than the target must error rather than silently truncate.
        assert!(
            be_bytes_to_i128(&[0x01; 17]).is_err(),
            "17 non-sign-extension bytes cannot fit Decimal128"
        );
        assert!(
            be_bytes_to_i256(&[0x01; 33]).is_err(),
            "33 non-sign-extension bytes cannot fit Decimal256"
        );
    }

    // Debezium/Confluent union-root framing: the writer schema's root is a `["null", record]`
    // union, so each body carries a leading union-branch varint that must be stripped before the
    // unwrapped record decodes. Exercises `union_record_indices` + `read_avro_long` re-framing,
    // which is otherwise only hit through the live pipeline.
    #[test]
    fn union_root_record_strips_branch_prefix_and_decodes() {
        const REC: &str = r#"{"type":"record","name":"Envelope","fields":[{"name":"id","type":"long"},{"name":"name","type":["null","string"],"default":null}]}"#;
        let union_json = format!(r#"["null",{REC}]"#);
        let union_schema = AvroWriterSchema::parse_str(&union_json).unwrap();
        let reader = AvroWriterSchema::parse_str(&union_json).unwrap();

        let id = 5u32;
        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap();
        decoder.register_writer_schema(id, &union_json).unwrap();

        // Value::Union(1, record) — to_avro_datum writes the record-branch varint + the record body,
        // exactly the wire shape a Debezium producer emits.
        let record_val = Value::Record(vec![
            ("id".to_string(), Value::Long(99)),
            (
                "name".to_string(),
                Value::Union(1, Box::new(Value::String("hi".into()))),
            ),
        ]);
        let body = to_avro_datum(&union_schema, Value::Union(1, Box::new(record_val))).unwrap();
        decoder.decode(&confluent_frame(id, &body)).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");

        assert_eq!(batch.num_rows(), 1);
        let ids = batch
            .column(batch.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("id is int64");
        assert_eq!(
            ids.value(0),
            99,
            "union-root body decodes after prefix strip"
        );
    }

    // Regression (Bugbot): the union branch index must be tracked PER writer id, not globally.
    // A single subject can carry a union-rooted writer (id A) and a plain-rooted writer (id B).
    // Registering the plain writer last must NOT change how the union writer's messages are
    // decoded. A global index would have union-stripping skipped for id A after B registers,
    // corrupting its bodies.
    #[test]
    fn mixed_union_and_plain_framing_decode_per_writer_id() {
        const REC: &str = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
        let union_json = format!(r#"["null",{REC}]"#);
        let union_schema = AvroWriterSchema::parse_str(&union_json).unwrap();
        let plain_schema = AvroWriterSchema::parse_str(REC).unwrap();
        let reader = AvroWriterSchema::parse_str(REC).unwrap();
        let (union_id, plain_id): (u32, u32) = (1, 2);

        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&reader)
            .unwrap();
        // Register union-rooted first, then plain-rooted — the ordering that a global index botches.
        decoder
            .register_writer_schema(union_id, &union_json)
            .unwrap();
        decoder.register_writer_schema(plain_id, REC).unwrap();

        // union-framed message (needs prefix strip)
        let union_body = to_avro_datum(
            &union_schema,
            Value::Union(
                1,
                Box::new(Value::Record(vec![("id".to_string(), Value::Long(11))])),
            ),
        )
        .unwrap();
        decoder
            .decode(&confluent_frame(union_id, &union_body))
            .unwrap();
        // plain-framed message (must NOT be prefix-stripped)
        let plain_body = to_avro_datum(
            &plain_schema,
            Value::Record(vec![("id".to_string(), Value::Long(22))]),
        )
        .unwrap();
        decoder
            .decode(&confluent_frame(plain_id, &plain_body))
            .unwrap();

        let batch = decoder.flush().unwrap().expect("a batch");
        assert_eq!(batch.num_rows(), 2, "both writer generations present");
        let ids = batch
            .column(batch.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("id is int64");
        let mut vals: Vec<i64> = (0..ids.len()).map(|i| ids.value(i)).collect();
        vals.sort();
        assert_eq!(
            vals,
            vec![11, 22],
            "each writer id decoded with its own framing"
        );
    }

    // Regression (Bugbot): a nullable target field absent from a decoded *nested* struct must be
    // filled with nulls (mirroring `coerce_batch_to_target`'s top-level handling and the vendored
    // reader), not error. A missing *required* nested field is still an error.
    #[test]
    fn coerce_struct_fills_missing_nullable_nested_field_with_nulls() {
        use arrow::array::Int64Array;
        use arrow_schema::Schema;

        // Source struct `s` has only `a`; the target adds a nullable `b` and (later) a required `c`.
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let src_struct = StructArray::new(
            Fields::from(vec![Field::new("a", DataType::Int64, false)]),
            vec![a],
            None,
        );
        let src_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "s",
                src_struct.data_type().clone(),
                false,
            )])),
            vec![Arc::new(src_struct)],
        )
        .unwrap();

        // Nullable `b` absent from the source → filled with nulls, `a` preserved.
        let ok_fields = Fields::from(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]);
        let ok_target = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(ok_fields),
            false,
        )]));
        let out = coerce_batch_to_target(&src_batch, &ok_target).unwrap();
        let s = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(
            s.column_by_name("b").unwrap().null_count(),
            3,
            "missing nullable nested field is all-null"
        );
        let a_out = s
            .column_by_name("a")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(a_out.values(), &[1, 2, 3], "present nested field preserved");

        // A missing *required* nested field is still a hard error.
        let bad_fields = Fields::from(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("c", DataType::Utf8, false),
        ]);
        let bad_target = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(bad_fields),
            false,
        )]));
        assert!(
            coerce_batch_to_target(&src_batch, &bad_target).is_err(),
            "missing required nested field must error"
        );
    }

    // Regression (Bugbot): a high-precision decimal whose underlying avro type is `fixed(n)` (not
    // `bytes`) decodes as FixedSizeBinary(n) after the logicalType strip; the reinterpretation
    // helpers must accept it identically to Binary. apache-avro produced Value::Decimal for both
    // physical encodings, so the vendored reader handled fixed-backed decimals — errors here would
    // be a migration regression. Covers all three targets: wide decimal_arb, nested Decimal128,
    // scaled Utf8.
    #[test]
    fn fixed_backed_high_precision_decimals_decode() {
        // -- wide decimal_arb on fixed(32), top level (previously u256) --
        const WIDE_FIXED: &str = r#"{"type":"record","name":"R","fields":[{"name":"v","type":{"type":"fixed","name":"F32","size":32,"logicalType":"decimal","precision":100,"scale":0}}]}"#;
        let mut payload = [0u8; 32];
        payload[0] = 0x0A;
        payload[31] = 0x01;
        let schema = AvroWriterSchema::parse_str(WIDE_FIXED).unwrap();
        let mut rec = Record::new(&schema).unwrap();
        rec.put("v", Value::Decimal(Decimal::from(payload.to_vec())));
        let body = to_avro_datum(&schema, rec).unwrap();
        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&schema)
            .unwrap();
        decoder.register_writer_schema(1, WIDE_FIXED).unwrap();
        decoder.decode(&confluent_frame(1, &body)).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");
        assert!(DecimalArbType::is_decimal_arb_field(
            &batch.schema().field(0).clone()
        ));
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("decimal_arb storage is LargeBinary");
        let decoded = DecimalArbValue::from_canonical_bytes_at_scale(col.value(0), 0).unwrap();
        let expected =
            DecimalArbValue::from_bigint_and_scale(BigInt::from_signed_bytes_be(&payload), 0);
        assert_eq!(decoded, expected, "fixed-backed wide decimal round-trips");

        // -- nested decimal on fixed(32) inside a record: target decimal_arb (previously
        // Decimal128(100, 0), before nested wide decimals routed losslessly) --
        const NESTED_FIXED: &str = r#"{"type":"record","name":"R","fields":[{"name":"inner","type":{"type":"record","name":"I","fields":[{"name":"amt","type":{"type":"fixed","name":"FA","size":32,"logicalType":"decimal","precision":100,"scale":0}}]}}]}"#;
        let mut amt = [0u8; 32];
        amt[30] = 0x04; // 0x04D2 == 1234
        amt[31] = 0xD2;
        let schema = AvroWriterSchema::parse_str(NESTED_FIXED).unwrap();
        let mut rec = Record::new(&schema).unwrap();
        rec.put(
            "inner",
            Value::Record(vec![(
                "amt".to_string(),
                Value::Decimal(Decimal::from(amt.to_vec())),
            )]),
        );
        let body = to_avro_datum(&schema, rec).unwrap();
        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&schema)
            .unwrap();
        decoder.register_writer_schema(2, NESTED_FIXED).unwrap();
        decoder.decode(&confluent_frame(2, &body)).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");
        let st = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let amt_field = st.fields().iter().find(|f| f.name() == "amt").unwrap();
        assert!(
            DecimalArbType::is_decimal_arb_field(amt_field),
            "nested fixed-backed wide decimal must be decimal_arb, got {:?}",
            amt_field.data_type()
        );
        let amt_col = st
            .column_by_name("amt")
            .unwrap()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("nested decimal_arb storage is LargeBinary");
        let amt_val = DecimalArbValue::from_canonical_bytes_at_scale(amt_col.value(0), 0).unwrap();
        assert_eq!(amt_val.to_canonical_string(), "1234");

        // -- scaled (precision 85, scale 4) on fixed(32): target decimal_arb (previously a
        // Utf8 decimal string) --
        const SCALED_FIXED: &str = r#"{"type":"record","name":"R","fields":[{"name":"amt","type":{"type":"fixed","name":"FS","size":32,"logicalType":"decimal","precision":85,"scale":4}}]}"#;
        let mut unscaled = [0u8; 32];
        unscaled[29] = 0x12; // 0x12D687 == 1234567 -> "123.4567" at scale 4
        unscaled[30] = 0xD6;
        unscaled[31] = 0x87;
        let schema = AvroWriterSchema::parse_str(SCALED_FIXED).unwrap();
        let mut rec = Record::new(&schema).unwrap();
        rec.put("amt", Value::Decimal(Decimal::from(unscaled.to_vec())));
        let body = to_avro_datum(&schema, rec).unwrap();
        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&schema)
            .unwrap();
        decoder.register_writer_schema(3, SCALED_FIXED).unwrap();
        decoder.decode(&confluent_frame(3, &body)).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("scaled fixed-backed decimal is decimal_arb (LargeBinary)");
        let val = DecimalArbValue::from_canonical_bytes_at_scale(col.value(0), 4).unwrap();
        assert_eq!(val.to_canonical_string(), "123.4567");
    }

    // Regression (Bugbot): a top-level decimal with precision > 76 AND non-zero scale is too wide
    // for Decimal256. arrow-avro decodes the stripped decimal as raw bytes; a generic Binary→Utf8
    // cast would yield garbage. The decode path previously formatted it as a scale-aware
    // Utf8 decimal string; it now lands as `streamling.decimal_arb`, keeping numeric
    // semantics instead of degrading to text. Either way, raw bytes must never leak through.
    #[test]
    fn scaled_high_precision_decimal_decodes_to_decimal_arb() {
        // precision 85, scale 4 → decimal_arb(85, 4).
        const SCHEMA: &str = r#"{"type":"record","name":"R","fields":[{"name":"amt","type":{"type":"bytes","logicalType":"decimal","precision":85,"scale":4}}]}"#;
        let schema = AvroWriterSchema::parse_str(SCHEMA).unwrap();

        // The target field is decimal_arb and carries the avro precision/scale.
        let target = convert_avro_schema_to_arrow(schema.clone());
        let amt_field = target.field(0);
        assert!(
            DecimalArbType::is_decimal_arb_field(amt_field),
            "wide scaled decimal must be decimal_arb, got {:?}",
            amt_field.data_type()
        );
        assert_eq!(
            DecimalArbType::precision_scale_from_field(amt_field),
            Some((85, 4)),
            "precision/scale carried on the decimal_arb field"
        );

        let id = 1u32;
        let mut decoder = ConfluentAvroDecoder::new()
            .with_reader_schema(&schema)
            .unwrap();
        decoder.register_writer_schema(id, SCHEMA).unwrap();

        // unscaled integer 1_234_567 with scale 4 → "123.4567".
        let mut rec = Record::new(&schema).unwrap();
        rec.put("amt", Value::Decimal(Decimal::from(vec![0x12, 0xD6, 0x87])));
        let body = to_avro_datum(&schema, rec).unwrap();
        decoder.decode(&confluent_frame(id, &body)).unwrap();
        let batch = decoder.flush().unwrap().expect("a batch");

        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("amt is decimal_arb (LargeBinary)");
        let val = DecimalArbValue::from_canonical_bytes_at_scale(col.value(0), 4).unwrap();
        assert_eq!(
            val.to_canonical_string(),
            "123.4567",
            "scaled high-precision decimal decodes as a decimal_arb value, not raw bytes"
        );
    }

    // STRM-6578: arrow-avro caps a decoder at `batch_size` rows (default 1024) and consumes 0
    // bytes past that. The Kafka source feeds up to `record_batch_size` messages per flush and
    // appends one `_gs_op` per message, so the cap must match and overflow must be loud.
    const ONE_LONG: &str = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;

    fn one_long_decoder(batch_size: usize) -> (ConfluentAvroDecoder, AvroWriterSchema) {
        let schema = AvroWriterSchema::parse_str(ONE_LONG).unwrap();
        let mut decoder = ConfluentAvroDecoder::new()
            .with_batch_size(batch_size)
            .with_reader_schema(&schema)
            .unwrap();
        decoder.register_writer_schema(1, ONE_LONG).unwrap();
        (decoder, schema)
    }

    fn one_long_frame(schema: &AvroWriterSchema, id: i64) -> Vec<u8> {
        let mut rec = Record::new(schema).unwrap();
        rec.put("id", Value::Long(id));
        confluent_frame(1, &to_avro_datum(schema, rec).unwrap())
    }

    #[test]
    fn decodes_every_message_past_arrow_avro_default_batch_size() {
        let n = 1025usize;
        let (mut decoder, schema) = one_long_decoder(n);
        for i in 0..n {
            let frame = one_long_frame(&schema, i as i64);
            assert_eq!(decoder.decode(&frame).unwrap(), frame.len(), "message {i}");
        }
        assert_eq!(decoder.flush().unwrap().expect("batch").num_rows(), n);
    }

    // What the Kafka source does after the loop above: append one `_gs_op` per message.
    #[test]
    fn per_message_op_column_matches_payload_rows_above_1024() {
        use arrow::array::StringArray;
        use arrow_schema::Schema;

        let record_batch_size = 1025usize;
        let (mut decoder, schema) = one_long_decoder(record_batch_size);
        let mut row_kinds = Vec::new();
        for i in 0..record_batch_size {
            decoder.decode(&one_long_frame(&schema, i as i64)).unwrap();
            row_kinds.push("INSERT");
        }
        let payload = decoder.flush().unwrap().expect("batch");

        let mut fields: Vec<Field> = payload
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("_gs_op", DataType::Utf8, false));
        let mut columns = payload.columns().to_vec();
        columns.push(Arc::new(StringArray::from(row_kinds)));

        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .unwrap_or_else(|e| panic!("payload rows = {}: {e}", payload.num_rows()));
        assert_eq!(batch.num_rows(), record_batch_size);
    }

    #[test]
    fn decode_past_batch_size_is_an_error_not_a_silent_drop() {
        let (mut decoder, schema) = one_long_decoder(1);
        decoder.decode(&one_long_frame(&schema, 0)).unwrap();
        let err = decoder
            .decode(&one_long_frame(&schema, 1))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("consumed 0 of") && err.contains("decoder full: true"),
            "{err}"
        );
        assert_eq!(decoder.flush().unwrap().expect("batch").num_rows(), 1);
    }
}
