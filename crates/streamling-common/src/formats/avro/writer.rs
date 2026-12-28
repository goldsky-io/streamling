//! Copied from the Arroyo project, which is licensed under the Apache License 2.0.
//! https://github.com/ArroyoSystems/arroyo/blob/master/crates/arroyo-formats/src/avro/ser.rs

use apache_avro::Schema;
use apache_avro::schema::{Name, Namespace};
use apache_avro::types::{Record, Value};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use datafusion::arrow::array::cast::AsArray;
use datafusion::arrow::array::types::{
    Date32Type, Date64Type, Decimal128Type, Float16Type, Float32Type, Float64Type, Int8Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt32Type, UInt64Type,
};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{Decimal256Type, i256};
use num_bigint::{BigInt, Sign};
use regex::Regex;
use serde_json::{Value as Json, json};

use crate::error::{Result, StreamlingError};
use std::collections::HashSet;
use std::sync::OnceLock;

trait SerializeTarget {
    fn add(&mut self, i: usize, name: &str, value: Value);
    fn is_some(&self, i: usize) -> bool;
}

impl SerializeTarget for Vec<Option<Record<'_>>> {
    fn add(&mut self, i: usize, name: &str, value: Value) {
        if let Some(r) = &mut self[i] {
            r.put(name, value);
        }
    }

    fn is_some(&self, i: usize) -> bool {
        self[i].is_some()
    }
}

impl SerializeTarget for Vec<Value> {
    fn add(&mut self, _: usize, _: &str, value: Value) {
        self.push(value);
    }

    fn is_some(&self, _: usize) -> bool {
        true
    }
}

/// Where a type is in a row. A record there takes its name from it.
struct Place {
    /// The name that a record here has in the schemas of topics. Not each place has its own: the
    /// items of all lists are `item_item`.
    name: String,
    /// The topic and every column, field and list on the way here.
    path: String,
    /// That of the record around it, for a `name` without one.
    namespace: Namespace,
}

impl Place {
    fn topic(name: &str) -> Place {
        Place {
            name: name.to_string(),
            path: name.to_string(),
            namespace: None,
        }
    }

    fn field(&self, name: &str) -> Place {
        Place {
            name: format!("{}_{name}", self.name),
            path: format!("{}_{name}", self.path),
            namespace: self.namespace.clone(),
        }
    }

    fn item(&self, name: &str) -> Place {
        Place {
            name: format!("item_{name}"),
            ..self.field(name)
        }
    }

    /// The first name for a record here that is not `taken`. Only the records before it have taken
    /// theirs, so a column that is added at the end changes no name.
    fn take_name(&self, taken: &mut HashSet<Name>) -> Name {
        let numbered = (2..).map(|n| format!("{}_{n}", self.path));
        [self.name.clone(), self.path.clone()]
            .into_iter()
            .chain(numbered)
            .map(|name| record_name(&name).fully_qualified_name(&self.namespace))
            .find(|name| taken.insert(name.clone()))
            .expect("there is always another number")
    }
}

/// The Avro name for `name`, which comes from a topic and its columns: they can have dashes, or parts
/// that start with a digit.
fn record_name(name: &str) -> Name {
    Name::new(name).unwrap_or_else(|_| {
        let mut parts: Vec<_> = name.split('.').map(sanitize_field).collect();
        for part in &mut parts {
            if !part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
                part.insert(0, '_');
            }
        }
        let name = parts.pop().unwrap_or_default();
        Name {
            name,
            namespace: (!parts.is_empty()).then(|| parts.join(".")),
        }
    })
}

/// Build the Avro record-schema JSON for a struct's `fields`, preserving nested
/// `logicalType` attributes (decimal, date, timestamp, …). Fails with the name of the field that has
/// a type Avro doesn't have, and that type.
///
/// This must be assembled as JSON directly: Avro's Parsing Canonical Form
/// (`Schema::canonical_form`) *strips* `logicalType`, so round-tripping a nested
/// struct schema through it silently demotes nested decimals to plain `bytes`
/// (the F7 cause — the value encoder then emits `Decimal` against a `Bytes`
/// schema and fails).
fn record_to_avro(
    place: Place,
    fields: &Fields,
    names: &mut HashSet<Name>,
) -> std::result::Result<Json, (String, DataType)> {
    let name = place.take_name(names);
    let record = Place {
        name: name.fullname(None),
        path: place.path,
        namespace: name.namespace,
    };
    let avro_fields = fields
        .iter()
        .map(|field| {
            field_to_avro(record.field(field.name()), field, names)
                .map_err(|unsupported| (field.name().clone(), unsupported))
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(json!({
        "type": "record",
        "name": record.name,
        "fields": avro_fields,
    }))
}

/// Computes an avro schema from an arrow schema. A column that Avro has no type for is a user
/// error that names it.
pub fn to_avro(name: &str, fields: &Fields) -> Result<Schema> {
    let schema = record_to_avro(Place::topic(name), fields, &mut HashSet::new()).map_err(
        |(column, dt)| {
            crate::streamling_user_err!(
                "column '{column}' cannot be written as Avro, which has no type for {dt}"
            )
        },
    )?;
    Schema::parse_str(&schema.to_string())
        .map_err(|e| crate::streamling_user_err!("the columns do not make an Avro record: {e}"))
}

/// The Avro field for `field`, or the type in it that Avro doesn't have.
fn field_to_avro(
    place: Place,
    field: &Field,
    names: &mut HashSet<Name>,
) -> std::result::Result<Json, DataType> {
    // decimal_arb fields are LargeBinary at the DataType level but
    // carry extension metadata that promotes them to Avro's `decimal`
    // logical type with the user-declared (precision, scale). Detect and
    // route here before falling through to the generic LargeBinary →
    // bytes mapping, which would otherwise lose numeric semantics.
    let mut schema = if let Some((precision, scale)) =
        crate::types::decimal_arb::DecimalArbType::precision_scale_from_field(field)
    {
        json!({
            "type": "bytes",
            "logicalType": "decimal",
            "scale": scale,
            "precision": precision,
        })
    } else {
        arrow_to_avro(place, field.data_type(), names)?
    };

    if field.is_nullable() {
        schema = json!({
            "type": ["null", schema]
        })
    }

    Ok(json!({
        "name": sanitize_field(field.name()),
        "type": schema
    }))
}

/// The plain type that `data_type` stands for, if it only stores the same values another way.
fn plain_type(data_type: &DataType) -> Option<DataType> {
    Some(match data_type {
        DataType::Int16 | DataType::UInt16 => DataType::Int32,
        DataType::BinaryView => DataType::LargeBinary,
        DataType::Dictionary(_, value) => value.as_ref().clone(),
        DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            DataType::List(item.clone())
        }
        DataType::Decimal32(precision, scale) | DataType::Decimal64(precision, scale) => {
            DataType::Decimal128(*precision, *scale)
        }
        _ => return None,
    })
}

fn arrow_to_avro(
    place: Place,
    dt: &DataType,
    names: &mut HashSet<Name>,
) -> std::result::Result<Json, DataType> {
    let typ = match dt {
        DataType::Boolean => "boolean",
        DataType::Int8 | DataType::Int32 | DataType::UInt8 => "int",
        // TODO: not all values of u64 can be represented as a long in avro
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "long",
        DataType::Float16 | DataType::Float32 => "float",
        DataType::Float64 => "double",
        // With or without a zone it is an instant, which is how `serialize_column` writes it.
        DataType::Timestamp(t, _) => {
            let logical = match t {
                TimeUnit::Microsecond | TimeUnit::Nanosecond => "timestamp-micros",
                TimeUnit::Millisecond | TimeUnit::Second => "timestamp-millis",
            };

            return Ok(json!({
                "type": "long",
                "logicalType": logical
            }));
        }
        DataType::Date32 | DataType::Date64 => {
            return Ok(json!({
                "type": "int",
                "logicalType": "date"
            }));
        }
        DataType::Time32(_) => {
            return Ok(json!({
                "type": "int",
                "logicalType": "time-millis"
            }));
        }
        DataType::Time64(_) => {
            return Ok(json!({
                "type": "long",
                "logicalType": "time-micros"
            }));
        }
        DataType::Binary | DataType::FixedSizeBinary(_) | DataType::LargeBinary => "bytes",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::List(t) => {
            return Ok(json!({
                "type": "array",
                "items": field_to_avro(place.item(t.name()), t, names)?,
            }));
        }
        // The keys of an Avro map are strings.
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(entry) if entry[0].data_type().is_string() => {
                return Ok(json!({
                    "type": "map",
                    "values": field_to_avro(place.field(entry[1].name()), &entry[1], names)?,
                }));
            }
            _ => return Err(dt.clone()),
        },
        DataType::Struct(fields) => {
            // Build the nested record JSON directly — NOT via canonical_form,
            // which strips nested logicalType (decimal/date/timestamp) and breaks
            // nested decimal encoding (F7).
            return record_to_avro(place, fields, names).map_err(|(_, unsupported)| unsupported);
        }
        // An Avro decimal has no negative scale.
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) if *scale < 0 => {
            return Err(dt.clone());
        }
        DataType::Decimal128(precision, scale) => {
            return Ok(json!({
                "type": "bytes",
                "logicalType": "decimal",
                "scale": scale,
                "precision": precision,
            }));
        }
        DataType::Decimal256(precision, scale) => {
            return Ok(json!({
                "type": "bytes",
                "logicalType": "decimal",
                "scale": scale,
                "precision": precision,
            }));
        }
        other => match plain_type(other) {
            Some(plain) => return arrow_to_avro(place, &plain, names),
            None => return Err(other.clone()),
        },
    };

    Ok(json!({
        "type": typ
    }))
}

/// The Avro type of the values of a column, and whether its schema has null too: a value of such a
/// schema has to name its branch. `schema` is that of the record with the field `name`, or for the
/// items of a list, which have no name, their own. `None` for a column the record doesn't have.
fn value_schema<'a>(schema: &'a Schema, name: &str) -> Option<(&'a Schema, bool)> {
    let schema = match schema {
        Schema::Record(record) if !name.is_empty() => {
            &record.fields[*record.lookup.get(name)?].schema
        }
        schema => schema,
    };
    Some(match schema {
        Schema::Union(union) => (union.variants().get(1)?, true),
        schema => (schema, false),
    })
}

fn sanitize_field(s: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"[^a-zA-Z0-9_.]").unwrap());

    re.replace_all(s, "_").replace('.', "__")
}

/// Convert canonical decimal_arb bytes (`[sign][big-endian unsigned magnitude]`)
/// into Avro's signed two's-complement big-endian representation of the unscaled
/// integer (`value × 10^scale`), which the Avro `decimal` logical type expects.
///
/// Canonical bytes already store the value at the column's declared scale,
/// so the BigInt decoded here is exactly the unscaled magnitude that Avro
/// expects — no further rescaling is required at write time.
fn decimal_arb_canonical_to_avro_bytes(canonical: &[u8]) -> Vec<u8> {
    // Empty payload guards against malformed cells; treat as zero so we
    // never panic on a row-by-row encode. Validity bitmap is the
    // authoritative null source per §4.
    if canonical.is_empty() {
        return vec![0x00];
    }
    let sign_byte = canonical[0];
    let magnitude = &canonical[1..];
    let bigint = match (sign_byte, magnitude.is_empty()) {
        (0xFF, false) => BigInt::from_bytes_be(Sign::Minus, magnitude),
        (_, true) => BigInt::from(0),
        // Treat any non-0xFF sign byte as non-negative; canonical encoder
        // only ever emits 0x00 or 0xFF.
        (_, false) => BigInt::from_bytes_be(Sign::Plus, magnitude),
    };
    bigint.to_signed_bytes_be()
}

#[allow(clippy::redundant_closure_call)]
fn serialize_column<T: SerializeTarget>(
    schema: &Schema,
    values: &mut T,
    name: &str,
    column: &ArrayRef,
    field: Option<&Field>,
) -> Result<()> {
    if let Some(plain) = plain_type(column.data_type()) {
        let column = cast(column, &plain)?;
        return serialize_column(schema, values, name, &column, field);
    }

    // Not the nullability of `field`: that of a batch can differ from the schema's.
    let Some((schema, nullable)) = value_schema(schema, name) else {
        return Ok(());
    };
    let null = || {
        crate::streamling_user_err!(
            "column '{}' has a null, but its Avro type has none",
            field.map_or(name, |f| f.name().as_str())
        )
    };
    macro_rules! put {
        ($i:expr, $value:expr) => {{
            let value: Option<Value> = $value;
            let value = if nullable {
                Value::Union(
                    value.is_some() as u32,
                    Box::new(value.unwrap_or(Value::Null)),
                )
            } else {
                value.ok_or_else(null)?
            };
            values.add($i, name, value);
        }};
    }

    // decimal_arb columns store canonical bytes in a LargeBinary
    // array but must surface as Avro's `decimal` logical type. We
    // detect via the field's extension metadata before falling through
    // to the generic LargeBinary → Bytes mapping below.
    if let Some(f) = field
        && crate::types::decimal_arb::DecimalArbType::precision_scale_from_field(f).is_some()
    {
        let array = column.as_binary::<i64>();
        for (i, v) in array.iter().enumerate() {
            if !values.is_some(i) {
                continue;
            }
            put!(
                i,
                v.map(|bytes| {
                    let avro_bytes = decimal_arb_canonical_to_avro_bytes(bytes);
                    Value::Decimal(apache_avro::Decimal::from(avro_bytes))
                })
            );
        }
        return Ok(());
    }

    let out_of_range = |value: i64, avro_type: &str| {
        crate::streamling_user_err!(
            "column '{}': {} value {value} does not fit the Avro {avro_type} type",
            field.map_or(name, |f| f.name().as_str()),
            column.data_type()
        )
    };

    // `$to_value` turns one non-null cell into an Avro value, or an error
    // for a cell the Avro type cannot hold.
    macro_rules! write_values {
        ($as_call:path, $to_value:expr) => {{
            for (i, v) in $as_call(column).iter().enumerate() {
                if !values.is_some(i) {
                    continue;
                }
                put!(i, v.map($to_value).transpose()?);
            }
        }};
    }

    macro_rules! write_arrow_value {
        ($as_call:path, $value_variant:path, $converter:expr) => {
            write_values!($as_call, |v| Ok::<Value, StreamlingError>($value_variant(
                $converter(v)
            )))
        };
    }

    macro_rules! write_primitive {
        ($primitive_type:ty, $rust_type:ty, $value_variant:path) => {
            write_arrow_value!(
                ArrayRef::as_primitive::<$primitive_type>,
                $value_variant,
                |v| Into::<$rust_type>::into(v)
            )
        };
    }

    match column.data_type() {
        DataType::Utf8 => {
            write_arrow_value!(ArrayRef::as_string::<i32>, Value::String, |v: &str| v
                .into())
        }
        DataType::LargeUtf8 => {
            write_arrow_value!(ArrayRef::as_string::<i64>, Value::String, |v: &str| v
                .into())
        }
        DataType::Utf8View => {
            write_arrow_value!(ArrayRef::as_string_view, Value::String, |v: &str| v.into())
        }
        DataType::Boolean => write_arrow_value!(ArrayRef::as_boolean, Value::Boolean, |v| v),

        DataType::Int8 => write_primitive!(Int8Type, i32, Value::Int),
        DataType::Int32 => write_primitive!(Int32Type, i32, Value::Int),
        DataType::Int64 => write_primitive!(Int64Type, i64, Value::Long),

        DataType::UInt8 => write_primitive!(UInt8Type, i32, Value::Int),
        DataType::UInt32 => write_primitive!(UInt32Type, i64, Value::Long),
        DataType::UInt64 => {
            write_arrow_value!(ArrayRef::as_primitive::<UInt64Type>, Value::Long, |v| v
                as i64)
        }

        DataType::Float16 => write_primitive!(Float16Type, f32, Value::Float),
        DataType::Float32 => write_primitive!(Float32Type, f32, Value::Float),
        DataType::Float64 => write_primitive!(Float64Type, f64, Value::Double),

        DataType::Decimal128(_, _) => {
            write_arrow_value!(
                ArrayRef::as_primitive::<Decimal128Type>,
                Value::Decimal,
                |v: i128| { v.to_be_bytes().into() }
            );
        }

        DataType::Decimal256(_, _) => {
            write_arrow_value!(
                ArrayRef::as_primitive::<Decimal256Type>,
                Value::Decimal,
                |v: i256| { v.to_be_bytes().into() }
            );
        }

        DataType::Timestamp(TimeUnit::Second, _) => {
            write_values!(ArrayRef::as_primitive::<TimestampSecondType>, |v: i64| v
                .checked_mul(1_000)
                .map(Value::TimestampMillis)
                .ok_or_else(|| out_of_range(v, "timestamp-millis")))
        }

        DataType::Timestamp(TimeUnit::Millisecond, _) => write_arrow_value!(
            ArrayRef::as_primitive::<TimestampMillisecondType>,
            Value::TimestampMillis,
            |v| v
        ),

        DataType::Timestamp(TimeUnit::Microsecond, _) => write_arrow_value!(
            ArrayRef::as_primitive::<TimestampMicrosecondType>,
            Value::TimestampMicros,
            |v| v
        ),

        DataType::Timestamp(TimeUnit::Nanosecond, _) => write_arrow_value!(
            ArrayRef::as_primitive::<TimestampNanosecondType>,
            Value::TimestampMicros,
            |v: i64| v.div_euclid(1_000)
        ),

        DataType::Time32(TimeUnit::Second) => {
            write_values!(ArrayRef::as_primitive::<Time32SecondType>, |v: i32| v
                .checked_mul(1_000)
                .map(Value::TimeMillis)
                .ok_or_else(|| out_of_range(v.into(), "time-millis")))
        }
        DataType::Time32(TimeUnit::Millisecond) => write_arrow_value!(
            ArrayRef::as_primitive::<Time32MillisecondType>,
            Value::TimeMillis,
            |v| v
        ),
        DataType::Time64(TimeUnit::Microsecond) => write_arrow_value!(
            ArrayRef::as_primitive::<Time64MicrosecondType>,
            Value::TimeMicros,
            |v| v
        ),
        DataType::Time64(TimeUnit::Nanosecond) => write_arrow_value!(
            ArrayRef::as_primitive::<Time64NanosecondType>,
            Value::TimeMicros,
            |v: i64| v.div_euclid(1_000)
        ),

        DataType::Date32 => {
            write_arrow_value!(ArrayRef::as_primitive::<Date32Type>, Value::Date, |v| v)
        }
        DataType::Date64 => write_values!(ArrayRef::as_primitive::<Date64Type>, |v: i64| {
            i32::try_from(v.div_euclid(86_400_000))
                .map(Value::Date)
                .map_err(|_| out_of_range(v, "date"))
        }),

        DataType::Binary => {
            write_arrow_value!(ArrayRef::as_binary::<i32>, Value::Bytes, |v: &[u8]| v
                .to_vec())
        }

        DataType::LargeBinary => {
            write_arrow_value!(ArrayRef::as_binary::<i64>, Value::Bytes, |v: &[u8]| v
                .to_vec())
        }

        DataType::FixedSizeBinary(_) => {
            write_arrow_value!(
                ArrayRef::as_fixed_size_binary,
                Value::Bytes,
                |v: &[u8]| v.to_vec()
            )
        }

        DataType::List(item) => {
            let Schema::Array(item_schema) = schema else {
                panic!(
                    "invalid avro schema -- list field {name} should correspond to array schema but is {schema:?}"
                );
            };

            for (i, items) in column.as_list::<i32>().iter().enumerate() {
                if !values.is_some(i) {
                    continue;
                }
                let items = items.map(|items| {
                    let mut v = vec![];
                    serialize_column(&item_schema.items, &mut v, "", &items, Some(item))?;
                    Ok::<_, StreamlingError>(Value::Array(v))
                });
                put!(i, items.transpose()?);
            }
        }

        DataType::Map(entries, _) => {
            let (Schema::Map(map_schema), DataType::Struct(entry)) = (schema, entries.data_type())
            else {
                return Err(crate::streamling_err!(
                    "map column '{name}' has the Avro type {schema:?}"
                ));
            };

            let map = column.as_map();
            for i in 0..map.len() {
                if !values.is_some(i) {
                    continue;
                }
                let entries = map.is_valid(i).then(|| {
                    let entries = map.value(i);
                    let keys = cast(entries.column(0), &DataType::Utf8)?;
                    let mut v = vec![];
                    let column = entries.column(1);
                    serialize_column(&map_schema.types, &mut v, "", column, Some(&entry[1]))?;
                    let keys = keys.as_string::<i32>().iter().flatten().map(str::to_string);
                    Ok::<_, StreamlingError>(Value::Map(keys.zip(v).collect()))
                });
                put!(i, entries.transpose()?);
            }
        }

        DataType::Struct(fields) => {
            let mut struct_values: Vec<_> = (0..column.len())
                .map(|i| {
                    (values.is_some(i) && column.is_valid(i)).then(|| Record::new(schema).unwrap())
                })
                .collect();

            for (field, column) in fields.iter().zip(column.as_struct().columns()) {
                let name = sanitize_field(field.name());
                serialize_column(
                    schema,
                    &mut struct_values,
                    &name,
                    column,
                    Some(field.as_ref()),
                )?;
            }

            for (i, v) in struct_values.into_iter().enumerate() {
                if values.is_some(i) {
                    put!(i, v.map(Into::into));
                }
            }
        }

        _ => unimplemented!("unsupported data type: {}", column.data_type()),
    };
    Ok(())
}

/// Serialize `batch` into Avro records for `schema`. Fails when a cell does
/// not fit its Avro type.
pub fn serialize(schema: &Schema, batch: &RecordBatch) -> Result<Vec<Value>> {
    let mut values = (0..batch.num_rows())
        .map(|_| Some(Record::new(schema).unwrap()))
        .collect::<Vec<_>>();

    for i in 0..batch.num_columns() {
        let column = batch.column(i);
        let field = &batch.schema().fields[i];

        let name = sanitize_field(field.name());
        serialize_column(schema, &mut values, &name, column, Some(field.as_ref()))?;
    }

    Ok(values.into_iter().flatten().map(|r| r.into()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::array::builder::{
        Int64Builder, ListBuilder, StringBuilder, StructBuilder,
    };
    use std::sync::Arc;

    /// Zero's canonical payload is a lone sign byte; on the Avro wire it must
    /// be the one-byte `0x00`, never an empty payload (Java's
    /// `new BigInteger(new byte[0])` throws). num-bigint's
    /// `to_signed_bytes_be` yields `[0]` for zero, so the encoder already
    /// does — pinned here.
    #[test]
    fn decimal_arb_zero_encodes_as_one_avro_byte() {
        use crate::types::decimal_arb::DecimalArbArrayBuilder;
        let mut b = DecimalArbArrayBuilder::with_capacity(3, "v", 10, 2).unwrap();
        for s in ["0", "0.00", "-0.00"] {
            b.append_str(s).unwrap();
        }
        let (raw, _, _) = b.finish().into_inner();
        for i in 0..3 {
            assert_eq!(
                decimal_arb_canonical_to_avro_bytes(raw.value(i)),
                vec![0x00],
                "row {i}"
            );
        }
        let mut b = DecimalArbArrayBuilder::with_capacity(2, "v", 10, 0).unwrap();
        b.append_str("1").unwrap();
        b.append_str("-1").unwrap();
        let (raw, _, _) = b.finish().into_inner();
        assert_eq!(
            decimal_arb_canonical_to_avro_bytes(raw.value(0)),
            vec![0x01]
        );
        assert_eq!(
            decimal_arb_canonical_to_avro_bytes(raw.value(1)),
            vec![0xff]
        );
    }

    /// A decimal nested inside a struct must keep its `decimal` logicalType in the
    /// generated Avro schema. Regression guard for F7: the struct path used
    /// `Schema::canonical_form()`, which strips logicalType and demoted nested
    /// decimals to plain `bytes` (the value encoder then emitted `Decimal` against
    /// a `Bytes` schema and failed). Covers both decimal_arb and standard Decimal128.
    #[test]
    fn nested_struct_decimal_keeps_logical_type_in_schema() {
        use crate::types::decimal_arb::DecimalArbType;

        let inner = vec![
            DecimalArbType::field("amt", 20, 0, false).unwrap(),
            Field::new("d128", DataType::Decimal128(10, 2), false),
        ];
        let arrow_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("inner", DataType::Struct(inner.into()), false),
        ]);

        let avro = to_avro("R", &arrow_schema.fields).unwrap();
        let json = serde_json::to_string(&avro).unwrap();

        // Both nested decimals must surface their decimal logicalType, not bytes.
        let decimal_count = json.matches("\"logicalType\":\"decimal\"").count();
        assert_eq!(
            decimal_count, 2,
            "both nested decimals must keep decimal logicalType; schema was: {json}"
        );
    }

    #[test]
    fn test_writing() {
        use apache_avro::types::Value::*;

        let address_fields = vec![
            Field::new("street", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
        ];

        let second_address_fields = vec![
            Field::new("street", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
        ];

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("favorite_number", DataType::Int32, false),
            Field::new("favorite_color", DataType::Utf8, true),
            Field::new("favorite_decimal", DataType::Decimal128(10, 5), false),
            Field::new(
                "address",
                DataType::Struct(address_fields.clone().into()),
                false,
            ),
            Field::new(
                "second_address",
                DataType::Struct(second_address_fields.clone().into()),
                true,
            ),
            Field::new(
                "numbers",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
        ]));

        let names = vec!["Alyssa", "Ben", "Charlie"];
        let favorite_numbers = vec![256, 7, 0];
        let favorite_colors = vec![None, Some("red"), None];
        let favorite_decimals = vec![100, 110, -3099];

        let mut address_builder = StructBuilder::from_fields(address_fields, 3);
        let mut second_address_builder = StructBuilder::from_fields(second_address_fields, 3);

        address_builder
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("123 Elm St");
        address_builder
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("Springfield");
        address_builder.append(true);
        second_address_builder
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("321 Pine St");
        second_address_builder
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("Sacramento");
        second_address_builder
            .field_builder::<StringBuilder>(2)
            .unwrap()
            .append_null();
        second_address_builder.append(true);

        address_builder
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("456 Oak St");
        address_builder
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("Boston");
        address_builder.append(true);
        second_address_builder
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("645 Glen Ave");
        second_address_builder
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("Santa Cruz");
        second_address_builder
            .field_builder::<StringBuilder>(2)
            .unwrap()
            .append_value("Ben");
        second_address_builder.append(true);

        address_builder
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("789 Pine St");
        address_builder
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("Calgary");
        address_builder.append(true);
        second_address_builder
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_null();
        second_address_builder
            .field_builder::<StringBuilder>(1)
            .unwrap()
            .append_null();
        second_address_builder
            .field_builder::<StringBuilder>(2)
            .unwrap()
            .append_null();
        second_address_builder.append(false);

        let mut numbers = ListBuilder::new(Int64Builder::new());
        numbers.append_value([Some(1), Some(2), Some(3)]);
        numbers.append_null();
        numbers.append_value([Some(4), Some(5)]);

        let avro_schema = to_avro("User", &arrow_schema.fields).unwrap();

        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(datafusion::arrow::array::StringArray::from(names)),
                Arc::new(datafusion::arrow::array::Int32Array::from(favorite_numbers)),
                Arc::new(datafusion::arrow::array::StringArray::from(favorite_colors)),
                Arc::new(
                    datafusion::arrow::array::Decimal128Array::from(favorite_decimals)
                        .with_precision_and_scale(10, 5)
                        .unwrap(),
                ),
                Arc::new(address_builder.finish()),
                Arc::new(second_address_builder.finish()),
                Arc::new(numbers.finish()),
            ],
        )
        .unwrap();

        let result: Vec<apache_avro::types::Value> = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![
                    ("name".to_string(), String("Alyssa".to_string())),
                    ("favorite_number".to_string(), Int(256)),
                    ("favorite_color".to_string(), Union(0, Box::new(Null))),
                    (
                        "favorite_decimal".to_string(),
                        Decimal(apache_avro::Decimal::from(100i128.to_be_bytes()))
                    ),
                    (
                        "address".to_string(),
                        Record(vec![
                            ("street".to_string(), String("123 Elm St".to_string())),
                            ("city".to_string(), String("Springfield".to_string())),
                        ])
                    ),
                    (
                        "second_address".to_string(),
                        Union(
                            1,
                            Box::new(Record(vec![
                                ("street".to_string(), String("321 Pine St".to_string())),
                                ("city".to_string(), String("Sacramento".to_string())),
                                ("name".to_string(), Union(0, Box::new(Null))),
                            ]))
                        )
                    ),
                    (
                        "numbers".to_string(),
                        Union(
                            1,
                            Box::new(Array(vec![
                                Union(1, Box::new(Long(1))),
                                Union(1, Box::new(Long(2))),
                                Union(1, Box::new(Long(3)))
                            ]))
                        )
                    )
                ]),
                Record(vec![
                    ("name".to_string(), String("Ben".to_string())),
                    ("favorite_number".to_string(), Int(7)),
                    (
                        "favorite_color".to_string(),
                        Union(1, Box::new(String("red".to_string())))
                    ),
                    (
                        "favorite_decimal".to_string(),
                        Decimal(apache_avro::Decimal::from(110i128.to_be_bytes()))
                    ),
                    (
                        "address".to_string(),
                        Record(vec![
                            ("street".to_string(), String("456 Oak St".to_string())),
                            ("city".to_string(), String("Boston".to_string())),
                        ])
                    ),
                    (
                        "second_address".to_string(),
                        Union(
                            1,
                            Box::new(Record(vec![
                                ("street".to_string(), String("645 Glen Ave".to_string())),
                                ("city".to_string(), String("Santa Cruz".to_string())),
                                (
                                    "name".to_string(),
                                    Union(1, Box::new(String("Ben".to_string())))
                                ),
                            ]))
                        )
                    ),
                    ("numbers".to_string(), Union(0, Box::new(Null)))
                ]),
                Record(vec![
                    ("name".to_string(), String("Charlie".to_string())),
                    ("favorite_number".to_string(), Int(0)),
                    ("favorite_color".to_string(), Union(0, Box::new(Null))),
                    (
                        "favorite_decimal".to_string(),
                        Decimal(apache_avro::Decimal::from((-3099i128).to_be_bytes()))
                    ),
                    (
                        "address".to_string(),
                        Record(vec![
                            ("street".to_string(), String("789 Pine St".to_string())),
                            ("city".to_string(), String("Calgary".to_string())),
                        ])
                    ),
                    ("second_address".to_string(), Union(0, Box::new(Null))),
                    (
                        "numbers".to_string(),
                        Union(
                            1,
                            Box::new(Array(vec![
                                Union(1, Box::new(Long(4))),
                                Union(1, Box::new(Long(5)))
                            ]))
                        )
                    )
                ]),
            ]
        )
    }

    #[test]
    fn test_timestamp_millisecond_serialization() {
        use apache_avro::types::Value::*;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));

        // 1710720000 seconds = 2024-03-18T00:00:00Z
        // In milliseconds: 1710720000 * 1000 = 1_710_720_000_000
        let ts_millis: i64 = 1_710_720_000_000;

        let mut builder = datafusion::arrow::array::builder::TimestampMillisecondBuilder::new();
        builder.append_value(ts_millis);

        let batch =
            RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![Record(vec![("ts".to_string(), TimestampMillis(ts_millis))])]
        );
    }

    #[test]
    fn test_time_serialization_every_unit() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::{
            Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
            Time64NanosecondArray,
        };

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Time32(TimeUnit::Second), false),
            Field::new("ms", DataType::Time32(TimeUnit::Millisecond), false),
            Field::new("us", DataType::Time64(TimeUnit::Microsecond), false),
            Field::new("ns", DataType::Time64(TimeUnit::Nanosecond), true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Time32SecondArray::from(vec![0, 86_399])),
                Arc::new(Time32MillisecondArray::from(vec![0, 86_399_999])),
                Arc::new(Time64MicrosecondArray::from(vec![0, 86_399_999_999])),
                Arc::new(Time64NanosecondArray::from(vec![
                    None,
                    Some(86_399_999_999_999),
                ])),
            ],
        )
        .unwrap();

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        let row = |s, ms, us, ns: Value| {
            Record(vec![
                ("s".to_string(), TimeMillis(s)),
                ("ms".to_string(), TimeMillis(ms)),
                ("us".to_string(), TimeMicros(us)),
                ("ns".to_string(), ns),
            ])
        };
        assert_eq!(
            result,
            vec![
                row(0, 0, 0, Union(0, Box::new(Null))),
                // Nanoseconds are truncated to Avro time-micros.
                row(
                    86_399_000,
                    86_399_999,
                    86_399_999_999,
                    Union(1, Box::new(TimeMicros(86_399_999_999)))
                ),
            ]
        );
        for value in &result {
            apache_avro::to_avro_datum(&avro_schema, value.clone()).unwrap();
        }
    }

    #[test]
    fn test_time32_second_overflow_is_an_error() {
        use datafusion::arrow::array::Time32SecondArray;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Time32(TimeUnit::Second),
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(Time32SecondArray::from(vec![i32::MAX]))],
        )
        .unwrap();

        let err = serialize(&to_avro("Test", &arrow_schema.fields).unwrap(), &batch).unwrap_err();
        assert!(
            err.to_string().contains(
                "column 't': Time32(s) value 2147483647 does not fit the Avro time-millis type"
            ),
            "{err}"
        );
    }

    #[test]
    fn test_pre_1970_timestamps_and_dates() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::{
            Date32Array, Date64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
            TimestampNanosecondArray, TimestampSecondArray,
        };
        const S_1900: i64 = -2_208_988_800;

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Timestamp(TimeUnit::Second, None), false),
            Field::new(
                "ms",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "us",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("ns", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
            Field::new("d", DataType::Date64, false),
            Field::new("d32", DataType::Date32, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(TimestampSecondArray::from(vec![-1, S_1900, 0])),
                Arc::new(TimestampMillisecondArray::from(vec![
                    -1,
                    S_1900 * 1_000,
                    -500,
                ])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    -1,
                    S_1900 * 1_000_000,
                    -500_000,
                ])),
                Arc::new(TimestampNanosecondArray::from(vec![
                    -1,
                    S_1900 * 1_000_000_000,
                    -500_000_000,
                ])),
                Arc::new(Date64Array::from(vec![-1, S_1900 * 1_000, -86_400_001])),
                Arc::new(Date32Array::from(vec![-1, -25_567, -2])),
            ],
        )
        .unwrap();

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        let row = |s, ms, us, ns, d| {
            Record(vec![
                ("s".to_string(), TimestampMillis(s)),
                ("ms".to_string(), TimestampMillis(ms)),
                ("us".to_string(), TimestampMicros(us)),
                ("ns".to_string(), TimestampMicros(ns)),
                ("d".to_string(), Date(d)),
                ("d32".to_string(), Date(d)),
            ])
        };
        assert_eq!(
            result,
            vec![
                // -1 ns floors to -1 us: 1969-12-31 23:59:59.999999.
                row(-1_000, -1, -1, -1, -1),
                row(
                    S_1900 * 1_000,
                    S_1900 * 1_000,
                    S_1900 * 1_000_000,
                    S_1900 * 1_000_000,
                    -25_567
                ),
                row(0, -500, -500_000, -500_000, -2),
            ]
        );
    }

    /// A cell the Avro type cannot hold fails the batch with the column name
    /// and raw value instead of panicking the sink.
    #[test]
    fn test_out_of_range_cell_is_an_error() {
        use datafusion::arrow::array::{Date64Array, TimestampSecondArray};

        let cases: Vec<(Field, ArrayRef, &str)> = vec![
            (
                Field::new(
                    "deadline",
                    DataType::Timestamp(TimeUnit::Second, None),
                    true,
                ),
                Arc::new(TimestampSecondArray::from(vec![
                    Some(1),
                    Some(i64::MAX / 10),
                ])),
                "922337203685477580",
            ),
            (
                Field::new("day", DataType::Date64, false),
                Arc::new(Date64Array::from(vec![
                    0,
                    (i32::MAX as i64 + 1) * 86_400_000,
                ])),
                "185542587187200000",
            ),
        ];
        for (field, array, raw) in cases {
            let name = field.name().clone();
            let arrow_schema = Arc::new(Schema::new(vec![field]));
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![array]).unwrap();
            let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
            let err = serialize(&avro_schema, &batch).unwrap_err().to_string();
            assert!(
                err.contains(&format!("'{name}'")) && err.contains(raw),
                "error should name column {name} and value {raw}: {err}"
            );
        }
    }

    #[test]
    fn test_timestamp_second_serialization() {
        use apache_avro::types::Value::*;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            false,
        )]));

        // 1710720000 seconds = 2024-03-18T00:00:00Z
        let ts_seconds: i64 = 1_710_720_000;

        let mut builder =
            datafusion::arrow::array::builder::TimestampSecondBuilder::new().with_timezone("UTC");
        builder.append_value(ts_seconds);

        let batch =
            RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        // Seconds are converted to millis for Avro's timestamp-millis logical type
        assert_eq!(
            result,
            vec![Record(vec![(
                "ts".to_string(),
                TimestampMillis(ts_seconds * 1_000)
            )])]
        );
    }

    #[test]
    fn the_schema_decides_whether_a_value_names_its_branch() {
        use datafusion::arrow::array::Int64Array;

        let schema = |nullable| {
            to_avro(
                "t",
                &vec![Field::new("x", DataType::Int64, nullable)].into(),
            )
            .unwrap()
        };
        let batch = |values: Vec<Option<i64>>| {
            let column: ArrayRef = Arc::new(Int64Array::from(values));
            RecordBatch::try_from_iter([("x", column)]).unwrap()
        };
        let row = |value| Value::Record(vec![("x".into(), value)]);

        let named = Value::Union(1, Box::new(Value::Long(7)));
        assert_eq!(
            serialize(&schema(true), &batch(vec![Some(7)])).unwrap(),
            [row(named)]
        );
        assert_eq!(
            serialize(&schema(false), &batch(vec![Some(7)])).unwrap(),
            [row(Value::Long(7))]
        );
        let error = serialize(&schema(false), &batch(vec![Some(7), None])).unwrap_err();
        assert!(
            error.to_string().contains("column 'x' has a null"),
            "{error}"
        );
    }

    #[test]
    fn timestamps_of_every_unit_and_zone_fit_their_schema() {
        use datafusion::arrow::{
            array::{Int64Array, ListArray, StructArray},
            buffer::OffsetBuffer,
        };

        let instants = Int64Array::from(vec![Some(1_710_720_000), None]);
        for unit in [
            TimeUnit::Second,
            TimeUnit::Millisecond,
            TimeUnit::Microsecond,
            TimeUnit::Nanosecond,
        ] {
            for zone in [None, Some("UTC"), Some("+02:00")] {
                let data_type = DataType::Timestamp(unit, zone.map(Into::into));
                let column = datafusion::arrow::compute::cast(&instants, &data_type).unwrap();
                let item = Arc::new(Field::new("item", data_type.clone(), true));
                let list = ListArray::new(
                    item.clone(),
                    OffsetBuffer::from_lengths([1, 1]),
                    column.clone(),
                    None,
                );
                let nested = StructArray::from(vec![(item, column.clone())]);
                let batch = RecordBatch::try_from_iter([
                    ("ts", column),
                    ("list", Arc::new(list) as ArrayRef),
                    ("nested", Arc::new(nested)),
                ])
                .unwrap();

                let schema = to_avro("Test", batch.schema().fields()).unwrap();
                for value in serialize(&schema, &batch).unwrap() {
                    assert!(value.validate(&schema), "{data_type}: {value:?}");
                }
            }
        }
    }

    #[test]
    fn a_column_is_written_like_the_plain_type_it_stands_for() {
        use datafusion::arrow::{
            array::{BinaryArray, Int64Array, ListArray, StringArray, StructArray},
            buffer::OffsetBuffer,
        };

        let numbers: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None, Some(300)]));
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("a")]));
        let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(b"a".as_ref()),
            None,
            Some(b"\xff"),
        ]));
        let item = || Arc::new(Field::new("item", DataType::Int64, true));
        let dictionary = |value| DataType::Dictionary(Box::new(DataType::Int32), Box::new(value));
        let rows = |column: &ArrayRef, data_type: &DataType| {
            let column = cast(column, data_type).unwrap();
            let item = Arc::new(Field::new("item", data_type.clone(), true));
            let list = ListArray::new(
                item.clone(),
                OffsetBuffer::from_lengths([2, 0, 1]),
                column.clone(),
                None,
            );
            let nested = StructArray::from(vec![(item, column.clone())]);
            let batch = RecordBatch::try_from_iter([
                ("plain", column),
                ("list", Arc::new(list) as ArrayRef),
                ("nested", Arc::new(nested)),
            ])
            .unwrap();
            let schema = to_avro("rows", batch.schema().fields()).unwrap();
            let rows = serialize(&schema, &batch).unwrap();
            (schema, rows)
        };

        for (column, data_type, plain) in [
            (&numbers, DataType::Int16, DataType::Int32),
            (&numbers, DataType::UInt16, DataType::Int32),
            (&bytes, DataType::BinaryView, DataType::Binary),
            (&text, dictionary(DataType::Utf8), DataType::Utf8),
            (&numbers, dictionary(DataType::Int64), DataType::Int64),
            (
                &numbers,
                DataType::Decimal32(9, 2),
                DataType::Decimal128(9, 2),
            ),
            (
                &numbers,
                DataType::Decimal64(18, 2),
                DataType::Decimal128(18, 2),
            ),
            (
                &numbers,
                DataType::LargeList(item()),
                DataType::List(item()),
            ),
            (
                &numbers,
                DataType::FixedSizeList(item(), 1),
                DataType::List(item()),
            ),
        ] {
            assert_eq!(
                rows(column, &data_type),
                rows(column, &plain),
                "{data_type}"
            );
        }
    }

    fn structure(fields: Vec<Field>) -> DataType {
        DataType::Struct(fields.into())
    }

    /// The full names of the records of a topic, in the order of its schema.
    fn record_names(topic: &str, fields: &[Field]) -> Vec<String> {
        fn visit(schema: &apache_avro::Schema, names: &mut Vec<String>) {
            match schema {
                apache_avro::Schema::Record(record) => {
                    names.push(record.name.fullname(None));
                    record.fields.iter().for_each(|f| visit(&f.schema, names));
                }
                apache_avro::Schema::Union(union) => {
                    union.variants().iter().for_each(|s| visit(s, names));
                }
                apache_avro::Schema::Array(array) => visit(&array.items, names),
                _ => {}
            }
        }
        let schema = to_avro(topic, &fields.to_vec().into()).unwrap();
        let mut names = vec![];
        visit(&schema, &mut names);
        names
    }

    #[test]
    fn a_topic_and_a_column_can_have_a_name_that_avro_does_not_allow() {
        let record = structure(vec![Field::new("z", DataType::Int64, true)]);
        for (topic, column, names) in [
            // The names that topics have.
            ("a.b_c", "x", ["a.b_c", "a.b_c_x"]),
            ("t", "x.y", ["t", "t_x.y"]),
            ("a-b.7c", "x", ["a_b._7c", "a_b._7c_x"]),
            ("t", "x-y", ["t", "t_x_y"]),
        ] {
            let fields = [Field::new(column, record.clone(), true)];
            assert_eq!(record_names(topic, &fields), names);
        }
    }

    fn list(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    #[test]
    fn a_record_changes_its_name_only_when_another_has_it() {
        let long = |name: &str| Field::new(name, DataType::Int64, true);
        let field = |name: &str, data_type| Field::new(name, data_type, true);
        let record = || structure(vec![long("z")]);
        let nested = || structure(vec![field("a", record())]);

        for (fields, names) in [
            // The names of the schemas that topics have.
            (
                vec![
                    field("x", nested()),
                    field("l", list(nested())),
                    field("y", record()),
                ],
                vec!["t", "t_x", "t_x_a", "item_item", "item_item_a", "t_y"],
            ),
            (
                vec![field("a.b", structure(vec![field("l", list(record()))]))],
                vec!["t", "t_a.b", "t_a.item_item"],
            ),
            (
                vec![
                    field("a.b", structure(vec![field("l", list(record()))])),
                    field("l", list(record())),
                ],
                vec!["t", "t_a.b", "t_a.item_item", "item_item"],
            ),
            // The names of the others.
            (
                vec![
                    field("x", list(nested())),
                    field("y", list(nested())),
                    field("z", list(list(record()))),
                ],
                vec![
                    "t",
                    "item_item",
                    "item_item_a",
                    "t_y_item",
                    "t_y_item_a",
                    "t_z_item_item",
                ],
            ),
            (
                vec![field(
                    "x",
                    list(structure(vec![field("l", list(record()))])),
                )],
                vec!["t", "item_item", "t_x_item_l_item"],
            ),
            (
                vec![field("x", nested()), field("x_a", nested())],
                vec!["t", "t_x", "t_x_a", "t_x_a_2", "t_x_a_2_a"],
            ),
            (
                vec![field("x_a", record()), field("x", nested())],
                vec!["t", "t_x_a", "t_x", "t_x_a_2"],
            ),
        ] {
            assert_eq!(record_names("t", &fields), names);
            for n in 0..fields.len() {
                let fewer = record_names("t", &fields[..n]);
                assert_eq!(fewer, names[..fewer.len()], "without the last columns");
            }
        }
    }

    /// Without a schema for one column there is none to register for the others.
    #[test]
    fn a_column_without_an_avro_type_is_an_error_that_names_it() {
        let duration = DataType::Duration(TimeUnit::Second);
        let nested = |data_type| Arc::new(Field::new("nested", data_type, true));
        for data_type in [
            duration.clone(),
            DataType::Null,
            DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano),
            DataType::Decimal128(10, -2),
            DataType::List(nested(duration.clone())),
            DataType::Struct(vec![nested(duration)].into()),
        ] {
            let fields = vec![
                Field::new("id", DataType::Int64, false),
                Field::new("bad", data_type.clone(), true),
            ];
            let error = to_avro("rows", &fields.into()).unwrap_err().to_string();
            assert!(error.contains("column 'bad'"), "{data_type}: {error}");
        }

        // Avro names have neither a dash nor a dot.
        let fields = ["a-b", "a_b"].map(|name| Field::new(name, DataType::Int64, true));
        let error = to_avro("rows", &fields.to_vec().into()).unwrap_err();
        assert!(error.to_string().contains("a_b"), "{error}");
    }

    #[test]
    fn test_timestamp_microsecond_serialization() {
        use apache_avro::types::Value::*;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));

        // 1710720000 seconds = 2024-03-18T00:00:00Z
        // In microseconds: 1710720000 * 1_000_000 = 1_710_720_000_000_000
        let ts_micros: i64 = 1_710_720_000_000_000;

        let mut builder = datafusion::arrow::array::builder::TimestampMicrosecondBuilder::new();
        builder.append_value(ts_micros);

        let batch =
            RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![Record(vec![("ts".to_string(), TimestampMicros(ts_micros))])]
        );
    }

    /// End-to-end test: build a RecordBatch matching the Stellar ledger
    /// `ledger_closed_at` schema — `Timestamp(Second, None)` — and verify
    /// it serializes correctly through the Avro writer as `TimestampMillis`.
    #[test]
    fn test_stellar_timestamp_second_no_tz_end_to_end() {
        use apache_avro::types::Value::*;

        // Mimics the Stellar ledger schema's timestamp column
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("ledger_sequence", DataType::UInt32, false),
            Field::new(
                "ledger_closed_at",
                DataType::Timestamp(TimeUnit::Second, None),
                false,
            ),
        ]));

        // Ledger 53000000 closed at 2024-03-18T00:00:00Z (Unix 1710720000)
        let ts_seconds: i64 = 1_710_720_000;

        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(datafusion::arrow::array::UInt32Array::from(vec![
                    53_000_000,
                ])),
                {
                    let mut b = datafusion::arrow::array::builder::TimestampSecondBuilder::new();
                    b.append_value(ts_seconds);
                    Arc::new(b.finish())
                },
            ],
        )
        .unwrap();

        let avro_schema = to_avro("StellarLedger", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![Record(vec![
                ("ledger_sequence".to_string(), Long(53_000_000)),
                (
                    "ledger_closed_at".to_string(),
                    TimestampMillis(ts_seconds * 1_000)
                ),
            ])]
        );
    }

    #[test]
    fn test_nested_records() {
        use apache_avro::types::Value::*;

        // Inner struct: { street: Utf8, city: Utf8 }
        let inner_fields = vec![
            Field::new("street", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
        ];

        let inner_item_field = Arc::new(Field::new(
            "inner_item",
            DataType::Struct(inner_fields.clone().into()),
            false,
        ));
        // Outer struct: { meta: Utf8, inner: List<Struct(inner_fields)> }
        let outer_fields = vec![
            Field::new("meta", DataType::Utf8, false),
            Field::new("inner", DataType::List(inner_item_field.clone()), false),
        ];

        let outer_item_field = Arc::new(Field::new(
            "outer_item",
            DataType::Struct(outer_fields.clone().into()),
            false,
        ));
        let root_fields = vec![Field::new(
            "outer",
            DataType::List(outer_item_field.clone()),
            false,
        )];

        let street_builder = StringBuilder::new();
        let city_builder = StringBuilder::new();
        let inner_struct_builder = StructBuilder::new(
            inner_fields.clone(),
            vec![Box::new(street_builder), Box::new(city_builder)],
        );

        let meta_builder = StringBuilder::new();
        let inner_list_builder =
            ListBuilder::new(inner_struct_builder).with_field(inner_item_field.clone());
        let outer_struct_builder = StructBuilder::new(
            outer_fields.clone(),
            vec![Box::new(meta_builder), Box::new(inner_list_builder)],
        );

        let mut outer_list_builder =
            ListBuilder::new(outer_struct_builder).with_field(outer_item_field.clone());

        for (meta_value, street_value, city_value) in
            [("m1", "s1", "c1"), ("m2", "s2", "c2"), ("m3", "s3", "c3")]
        {
            let outer_values = outer_list_builder.values();

            // Fill the OUTER struct's fields
            // meta
            {
                let meta = outer_values.field_builder::<StringBuilder>(0).unwrap();
                meta.append_value(meta_value);
            }

            // inner: List<Struct{street, city}> (for this OUTER struct)
            {
                let inner_list = outer_values
                    .field_builder::<ListBuilder<StructBuilder>>(1)
                    .unwrap();
                let inner_values = inner_list.values(); // &mut StructBuilder (inner struct)

                // inner[0]
                {
                    {
                        let street = inner_values.field_builder::<StringBuilder>(0).unwrap();
                        street.append_value(street_value);
                    }

                    {
                        let city = inner_values.field_builder::<StringBuilder>(1).unwrap();
                        city.append_value(city_value);
                    }

                    inner_values.append(true); // finish one inner struct
                }

                inner_list.append(true); // finish the inner list for this OUTER struct
            }

            outer_values.append(true); // finish the OUTER struct
            outer_list_builder.append(true); // finish one element in root.outer
        }

        let outer_array: ArrayRef = Arc::new(outer_list_builder.finish());
        let arrow_schema = Arc::new(Schema::new(root_fields));

        let avro_schema = to_avro("Outer", &arrow_schema.fields).unwrap();
        println!("Avro schema: {}", avro_schema.canonical_form());

        let batch = RecordBatch::try_new(arrow_schema, vec![outer_array]).unwrap();

        let result: Vec<apache_avro::types::Value> = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![(
                    "outer".to_string(),
                    Array(vec![Record(vec![
                        ("meta".to_string(), String("m1".to_string())),
                        (
                            "inner".to_string(),
                            Array(vec![Record(vec![
                                ("street".to_string(), String("s1".to_string())),
                                ("city".to_string(), String("c1".to_string())),
                            ])]),
                        ),
                    ])]),
                )]),
                Record(vec![(
                    "outer".to_string(),
                    Array(vec![Record(vec![
                        ("meta".to_string(), String("m2".to_string())),
                        (
                            "inner".to_string(),
                            Array(vec![Record(vec![
                                ("street".to_string(), String("s2".to_string())),
                                ("city".to_string(), String("c2".to_string())),
                            ])]),
                        ),
                    ])]),
                )]),
                Record(vec![(
                    "outer".to_string(),
                    Array(vec![Record(vec![
                        ("meta".to_string(), String("m3".to_string())),
                        (
                            "inner".to_string(),
                            Array(vec![Record(vec![
                                ("street".to_string(), String("s3".to_string())),
                                ("city".to_string(), String("c3".to_string())),
                            ])]),
                        ),
                    ])]),
                )]),
            ]
        );
    }

    /// Regression test for the `unimplemented!("unsupported data type:
    /// FixedSizeBinary(32)")` panic. A Kafka avro decimal with precision > 76
    /// is read in as a U256, backed by `FixedSizeBinary(32)`; serializing it
    /// back out must not panic and should emit the raw bytes.
    #[test]
    fn test_fixed_size_binary_serialization() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::FixedSizeBinaryArray;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "balance",
            DataType::FixedSizeBinary(32),
            false,
        )]));

        // Two 32-byte big-endian values, as a U256 column would hold.
        let row0 = [0u8; 32];
        let mut row1 = [0u8; 32];
        row1[30] = 0x01;
        row1[31] = 0x00; // == 256

        let array = FixedSizeBinaryArray::try_from_iter(vec![row0, row1].into_iter()).unwrap();

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(array)]).unwrap();
        let avro_schema = to_avro("U256Record", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![("balance".to_string(), Bytes(row0.to_vec()))]),
                Record(vec![("balance".to_string(), Bytes(row1.to_vec()))]),
            ]
        );
    }

    #[test]
    fn test_fixed_size_binary_nullable_serialization() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::FixedSizeBinaryArray;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "maybe_hash",
            DataType::FixedSizeBinary(4),
            true,
        )]));

        let array = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            vec![Some(vec![1u8, 2, 3, 4]), None, Some(vec![5u8, 6, 7, 8])].into_iter(),
            4,
        )
        .unwrap();

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(array)]).unwrap();
        let avro_schema = to_avro("MaybeHash", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![(
                    "maybe_hash".to_string(),
                    Union(1, Box::new(Bytes(vec![1, 2, 3, 4])))
                )]),
                Record(vec![("maybe_hash".to_string(), Union(0, Box::new(Null)))]),
                Record(vec![(
                    "maybe_hash".to_string(),
                    Union(1, Box::new(Bytes(vec![5, 6, 7, 8])))
                )]),
            ]
        );
    }

    #[test]
    fn test_large_binary_serialization() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::LargeBinaryArray;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::LargeBinary,
            true,
        )]));

        let array =
            LargeBinaryArray::from(vec![Some(b"hello".as_ref()), None, Some(b"world".as_ref())]);

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(array)]).unwrap();
        let avro_schema = to_avro("Payload", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![(
                    "payload".to_string(),
                    Union(1, Box::new(Bytes(b"hello".to_vec())))
                )]),
                Record(vec![("payload".to_string(), Union(0, Box::new(Null)))]),
                Record(vec![(
                    "payload".to_string(),
                    Union(1, Box::new(Bytes(b"world".to_vec())))
                )]),
            ]
        );
    }

    /// Regression test for the `unimplemented!("unsupported data type:
    /// LargeUtf8")` panic. EVM datasets declare unbounded string columns
    /// (log `data`, transaction calldata `input`) as `LargeUtf8` to avoid
    /// i32 string-offset overflow; serializing them to a Kafka avro sink
    /// must emit plain avro strings, exactly like `Utf8`.
    #[test]
    fn test_large_utf8_serialization() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::LargeStringArray;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "data",
            DataType::LargeUtf8,
            false,
        )]));

        let array = LargeStringArray::from(vec!["0xdeadbeef", ""]);

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(array)]).unwrap();
        let avro_schema = to_avro("LogData", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![("data".to_string(), String("0xdeadbeef".to_string()))]),
                Record(vec![("data".to_string(), String("".to_string()))]),
            ]
        );
    }

    #[test]
    fn test_large_utf8_nullable_serialization() {
        use apache_avro::types::Value::*;
        use datafusion::arrow::array::LargeStringArray;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "input",
            DataType::LargeUtf8,
            true,
        )]));

        let array = LargeStringArray::from(vec![Some("0x00"), None, Some("0xffff")]);

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(array)]).unwrap();
        let avro_schema = to_avro("TxInput", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        assert_eq!(
            result,
            vec![
                Record(vec![(
                    "input".to_string(),
                    Union(1, Box::new(String("0x00".to_string())))
                )]),
                Record(vec![("input".to_string(), Union(0, Box::new(Null)))]),
                Record(vec![(
                    "input".to_string(),
                    Union(1, Box::new(String("0xffff".to_string())))
                )]),
            ]
        );
    }

    // ------- decimal_arb Avro schema generation -------

    #[test]
    fn decimal_arb_field_emits_avro_decimal_logical_type() {
        // A `decimal_arb(100, 18)` field on the Arrow side must surface as
        // an Avro `bytes` logical-type `decimal` with the declared
        // precision and scale. The previous behavior (LargeBinary → plain
        // "bytes") would have lost numeric semantics on the consumer side.
        let field =
            crate::types::decimal_arb::DecimalArbType::field("amount", 100, 18, false).unwrap();
        let avro_field =
            field_to_avro(Place::topic("payload"), &field, &mut HashSet::new()).unwrap();
        // The schema is: { "name": "amount", "type": { ... decimal logical ... } }
        let type_field = avro_field.get("type").unwrap();
        assert_eq!(type_field.get("type").unwrap(), "bytes");
        assert_eq!(type_field.get("logicalType").unwrap(), "decimal");
        assert_eq!(type_field.get("precision").unwrap(), 100);
        assert_eq!(type_field.get("scale").unwrap(), 18);
    }

    #[test]
    fn decimal_arb_nullable_field_wraps_in_union() {
        // Nullable Avro fields wrap the schema in a union with "null".
        // The decimal logical type → outer union gets the inner schema
        // under the second variant (whose 'type' contains the bytes/
        // logicalType/precision/scale shape directly, NOT under a "type"
        // key).
        let field =
            crate::types::decimal_arb::DecimalArbType::field("amount", 80, 30, true).unwrap();
        let avro_field =
            field_to_avro(Place::topic("payload"), &field, &mut HashSet::new()).unwrap();
        let nested_type = avro_field.get("type").unwrap();
        // {"type": ["null", { ... decimal ... }]}
        let outer = nested_type.get("type").unwrap();
        let arr = outer.as_array().expect("nullable type is union array");
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0], "null");
        assert_eq!(arr[1].get("logicalType").unwrap(), "decimal");
        assert_eq!(arr[1].get("precision").unwrap(), 80);
        assert_eq!(arr[1].get("scale").unwrap(), 30);
    }

    #[test]
    fn plain_large_binary_field_still_maps_to_bytes() {
        // Regression guard: LargeBinary without decimal_arb metadata stays
        // as plain Avro `bytes` (no logical type promotion). The shape is
        // {"type": "bytes"} (the avro schema for primitive types is itself
        // wrapped in an object by arrow_to_avro).
        let field = Field::new("blob", DataType::LargeBinary, false);
        let avro_field =
            field_to_avro(Place::topic("payload"), &field, &mut HashSet::new()).unwrap();
        let nested_type = avro_field.get("type").unwrap();
        // No logicalType key — stays as plain bytes.
        assert!(nested_type.get("logicalType").is_none());
        assert_eq!(nested_type.get("type").unwrap(), "bytes");
    }

    // ------- decimal_arb Avro value serialization -------

    use std::str::FromStr;

    /// Decode an Avro `Value::Decimal` payload back into a canonical
    /// decimal_arb byte payload at `scale`. Mirrors
    /// `arrow_array_reader::resolve_decimal_arb_canonical_bytes` so these
    /// writer tests stay self-contained while still exercising the
    /// symmetric encoder/decoder contract.
    fn avro_decimal_value_to_canonical_bytes(v: &Value, scale: u32) -> Vec<u8> {
        use crate::types::decimal_arb::DecimalArbValue;
        let inner = if let Value::Union(_, b) = v { b } else { v };
        match inner {
            Value::Decimal(d) => {
                let bytes = <Vec<u8>>::try_from(d).expect("decimal -> bytes");
                let bigint = BigInt::from_signed_bytes_be(&bytes);
                let value = DecimalArbValue::from_bigint_and_scale(bigint, scale as i64);
                value.to_canonical_bytes_at_scale(scale)
            }
            other => panic!("expected Value::Decimal, got {:?}", other),
        }
    }

    /// Build a single-column `RecordBatch` of `decimal_arb(precision, scale)`
    /// from a list of canonical decimal text values (or NULL).
    fn build_decimal_arb_batch(
        precision: u32,
        scale: u32,
        nullable: bool,
        values: &[Option<&str>],
    ) -> (Arc<Schema>, RecordBatch) {
        use crate::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType};

        let mut builder =
            DecimalArbArrayBuilder::with_capacity(values.len(), "amount", precision, scale)
                .expect("builder");
        for v in values {
            match v {
                Some(s) => builder.append_str(s).expect("append"),
                None => builder.append_null(),
            }
        }
        let (raw, _, _) = builder.finish().into_inner();
        let field = DecimalArbType::field("amount", precision, scale, nullable).expect("field");
        let arrow_schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(raw)]).expect("batch");
        (arrow_schema, batch)
    }

    #[test]
    fn decimal_arb_round_trips_positive_value() {
        // precision/scale chosen to exercise the > Decimal256 (76) regime.
        let (arrow_schema, batch) = build_decimal_arb_batch(80, 4, false, &[Some("123.4500")]);

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        let Value::Record(fields) = &result[0] else {
            panic!("expected Record, got {:?}", result[0]);
        };
        let (_, decimal_value) = &fields[0];
        let canonical = avro_decimal_value_to_canonical_bytes(decimal_value, 4);

        // Expected canonical bytes for 123.45 at scale=4 → unscaled 1234500.
        let expected = crate::types::decimal_arb::DecimalArbValue::from_str("123.4500")
            .unwrap()
            .to_canonical_bytes_at_scale(4);
        assert_eq!(canonical, expected);
        // Sign byte should be 0x00 (non-negative) and magnitude non-empty.
        assert_eq!(canonical[0], 0x00);
        assert!(canonical.len() > 1);
    }

    #[test]
    fn decimal_arb_round_trips_negative_value() {
        let (arrow_schema, batch) = build_decimal_arb_batch(80, 6, false, &[Some("-0.000123")]);

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        let Value::Record(fields) = &result[0] else {
            panic!("expected Record");
        };
        let (_, decimal_value) = &fields[0];
        let canonical = avro_decimal_value_to_canonical_bytes(decimal_value, 6);

        let expected = crate::types::decimal_arb::DecimalArbValue::from_str("-0.000123")
            .unwrap()
            .to_canonical_bytes_at_scale(6);
        assert_eq!(canonical, expected);
        // Negative-value canonical bytes start with the sign byte 0xFF.
        assert_eq!(canonical[0], 0xFF);
    }

    #[test]
    fn decimal_arb_round_trips_null_value() {
        let (arrow_schema, batch) =
            build_decimal_arb_batch(80, 4, true, &[Some("1.0000"), None, Some("-2.5000")]);

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        // Row 0: positive
        let Value::Record(fields0) = &result[0] else {
            panic!("expected Record");
        };
        let Value::Union(branch_idx, payload) = &fields0[0].1 else {
            panic!("nullable decimal_arb should be encoded as a Union");
        };
        assert_eq!(
            *branch_idx, 1,
            "non-null cell takes the second union branch"
        );
        assert!(matches!(payload.as_ref(), Value::Decimal(_)));

        // Row 1: NULL
        let Value::Record(fields1) = &result[1] else {
            panic!("expected Record");
        };
        let Value::Union(branch_idx, payload) = &fields1[0].1 else {
            panic!("nullable decimal_arb should be encoded as a Union");
        };
        assert_eq!(*branch_idx, 0, "null cell takes the first union branch");
        assert!(matches!(payload.as_ref(), Value::Null));

        // Row 2: negative — round-trips
        let Value::Record(fields2) = &result[2] else {
            panic!("expected Record");
        };
        let canonical2 = avro_decimal_value_to_canonical_bytes(&fields2[0].1, 4);
        let expected2 = crate::types::decimal_arb::DecimalArbValue::from_str("-2.5000")
            .unwrap()
            .to_canonical_bytes_at_scale(4);
        assert_eq!(canonical2, expected2);
    }

    #[test]
    fn decimal_arb_round_trips_wide_precision_value() {
        // A 100-digit integer value — well outside Decimal128/Decimal256
        // range — proves we don't depend on a fixed-width integer path.
        let big = "1".to_string() + &"0".repeat(99); // 1e99 (100-digit integer)
        let (arrow_schema, batch) = build_decimal_arb_batch(120, 0, false, &[Some(&big)]);

        let avro_schema = to_avro("Test", &arrow_schema.fields).unwrap();
        let result = serialize(&avro_schema, &batch).unwrap();

        let Value::Record(fields) = &result[0] else {
            panic!("expected Record");
        };
        let canonical = avro_decimal_value_to_canonical_bytes(&fields[0].1, 0);
        let expected = crate::types::decimal_arb::DecimalArbValue::from_str(&big)
            .unwrap()
            .to_canonical_bytes_at_scale(0);
        assert_eq!(canonical, expected);
    }
}
