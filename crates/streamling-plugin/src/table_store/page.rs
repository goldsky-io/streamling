//! Rows as JSON, in bounded pages, each validated to read back the same. A
//! row's identity is its key as typed JSON, because Arrow's row encoding may
//! differ between processes. Floats and durations are saved as the integers
//! their bits spell, because JSON has no NaN or infinity and Arrow can't read
//! the durations it writes.
use super::range::encode_range;
use super::*;
use arrow::array::{ArrayData, make_array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use sha2::{Digest, Sha256};
use streamling_common::formats::{
    FromArrowConverter,
    json::{FromArrowToJsonConverter, JsonToArrowConverter},
};

pub(super) const PAGE_BYTES: usize = 256 * 1024;
pub(super) const PAGE_ROWS: usize = 128;

/// The next page of `keys`, at least one: each key's hash and its row, `None`
/// for a deleted key. A single oversized row can exceed the byte target.
pub(super) fn encode_page<'a>(
    table: &str,
    ns: &Namespace,
    keys: &mut impl Iterator<Item = &'a Box<[u8]>>,
) -> Result<Vec<(KeyHash, Option<SavedRow>)>> {
    let mut page_keys = Vec::new();
    let mut locations = Vec::new();
    let mut rows: Vec<Option<Vec<u8>>> = Vec::new();
    let mut page_bytes = 0;
    for key in keys.by_ref() {
        page_keys.push(key);
        page_bytes += key.len();
        rows.push(match ns.index.get(key) {
            Some(entry) => {
                let at = entry.location;
                let row = to_json(&ns.batch(at.chunk).slice(at.row, 1))
                    .streamling_with_context(|| {
                        format!(
                            "table '{table}': cannot save a row of namespace '{}'",
                            ns.spec.name
                        )
                    })?
                    .pop();
                page_bytes += row.as_ref().map_or(0, Vec::len);
                locations.push(at);
                row
            }
            None => None,
        });
        if page_keys.len() >= PAGE_ROWS || page_bytes >= PAGE_BYTES {
            break;
        }
    }
    let encoded = rows.iter().flatten().map(Vec::as_slice);
    let decoded = decode(&ns.spec.schema, encoded).streamling_with_context(|| {
        format!(
            "table '{table}': cannot save the rows of namespace '{}'",
            ns.spec.name
        )
    })?;
    let stored = ns.rows_at(&locations)?;
    check_same(table, ns, &decoded, &stored)?;
    let ranges = match ns.range_index {
        Some(column) => encode_range(stored.column(column))?,
        None => None,
    };
    let mut ranges = ranges.map(Vec::into_iter);
    let rows = rows.into_iter().map(|row| {
        row.map(|json| SavedRow {
            json,
            range: ranges.as_mut().and_then(Iterator::next),
        })
    });
    let hashes = hash_keys(table, ns, page_keys.iter().map(|key| key.as_ref()))?;
    Ok(hashes.into_iter().zip(rows).collect())
}

/// The hash of each of `keys`, which are encoded like the index's.
pub(super) fn hash_keys<'a>(
    table: &str,
    ns: &Namespace,
    keys: impl Iterator<Item = &'a [u8]>,
) -> Result<Vec<KeyHash>> {
    let parser = ns.converter.parser();
    let columns = ns
        .converter
        .convert_rows(keys.map(|key| parser.parse(key)))?;
    let schema = Arc::new(ns.spec.schema.project(&ns.key_indices)?);
    let typed = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let rows = to_json(&typed)?;
    let decoded = decode(&schema, rows.iter().map(Vec::as_slice))?;
    check_same(table, ns, &decoded, &typed)?;
    Ok(rows.iter().map(|row| Sha256::digest(row).into()).collect())
}

/// Fails, naming the first value that differs, unless `decoded` is `rows`,
/// whose columns include the key.
fn check_same(
    table: &str,
    ns: &Namespace,
    decoded: &RecordBatch,
    rows: &RecordBatch,
) -> Result<()> {
    if decoded == rows {
        return Ok(());
    }
    let differs = |column: usize, row: usize| {
        decoded.column(column).slice(row, 1) != rows.column(column).slice(row, 1)
    };
    let (column, row) = (0..rows.num_columns())
        .flat_map(|column| (0..rows.num_rows()).map(move |row| (column, row)))
        .find(|&(column, row)| differs(column, row))
        .ok_or_else(|| streamling_err!("table '{}': JSON changed the rows' schema", table))?;
    let mut key = Vec::new();
    for name in &ns.spec.key {
        let values = rows
            .column_by_name(name)
            .expect("the rows include their key");
        key.push(array_value_to_string(values, row)?);
    }
    streamling_bail!(
        "table '{}': column '{}' of namespace '{}' has a value that cannot be saved, in the row \
         with key ({})",
        table,
        rows.schema_ref().field(column).name(),
        ns.spec.name,
        key.join(", ")
    )
}

/// Fails, naming the column, if `spec` has a type that can't be saved.
pub(super) fn check_types(table: &str, spec: &NamespaceSpec) -> Result<()> {
    for field in spec.schema.fields() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            field.as_ref().clone().with_nullable(true),
        ]));
        let row = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![new_null_array(field.data_type(), 1)],
        )?;
        let saved = to_json(&row).and_then(|json| decode(&schema, json.iter().map(Vec::as_slice)));
        if !saved.is_ok_and(|saved| saved == row) {
            streamling_user_bail!(
                "table '{}': column '{}' of namespace '{}' has type {}, which its backend cannot \
                 save; cast it to another type in the table's SQL",
                table,
                field.name(),
                spec.name,
                field.data_type()
            );
        }
    }
    Ok(())
}

fn to_json(batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    let batch = with_schema(batch, &saved_schema(batch.schema_ref()))?;
    Ok(FromArrowToJsonConverter::new().convert_from_batch(&batch)?)
}

pub(super) fn decode<'a>(
    schema: &SchemaRef,
    rows: impl Iterator<Item = &'a [u8]>,
) -> Result<RecordBatch> {
    let rows: Vec<&[u8]> = rows.collect();
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let batch = JsonToArrowConverter::try_new(saved_schema(schema), true, None, false)?
        .decode_ndjson(&rows.join(&b'\n'))?;
    if batch.num_rows() != rows.len() {
        streamling_bail!("{} saved rows decoded to {}", rows.len(), batch.num_rows());
    }
    with_schema(&batch, schema)
}

/// `schema` with each float and duration, nested ones included, replaced by an
/// integer of its width.
fn saved_schema(schema: &SchemaRef) -> SchemaRef {
    fn field(field: &FieldRef) -> FieldRef {
        Arc::new(Field::clone(field).with_data_type(data_type(field.data_type())))
    }
    fn data_type(of: &DataType) -> DataType {
        match of {
            DataType::Float16 => DataType::UInt16,
            DataType::Float32 => DataType::UInt32,
            DataType::Float64 => DataType::UInt64,
            DataType::Duration(_) => DataType::Int64,
            DataType::List(item) => DataType::List(field(item)),
            DataType::LargeList(item) => DataType::LargeList(field(item)),
            DataType::ListView(item) => DataType::ListView(field(item)),
            DataType::LargeListView(item) => DataType::LargeListView(field(item)),
            DataType::FixedSizeList(item, size) => DataType::FixedSizeList(field(item), *size),
            DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
            DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
            DataType::Dictionary(key, value) => {
                DataType::Dictionary(key.clone(), Box::new(data_type(value)))
            }
            DataType::RunEndEncoded(ends, values) => {
                DataType::RunEndEncoded(Arc::clone(ends), field(values))
            }
            other => other.clone(),
        }
    }
    let fields: Vec<FieldRef> = schema.fields().iter().map(field).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// `batch` with its values read as the types of `schema`, which differs only
/// by [`saved_schema`].
fn with_schema(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    fn reinterpret(data: ArrayData, to: &DataType) -> ArrayData {
        if data.data_type() == to {
            return data;
        }
        let child_types: Vec<&DataType> = match to {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::ListView(item)
            | DataType::LargeListView(item)
            | DataType::FixedSizeList(item, _)
            | DataType::Map(item, _) => vec![item.data_type()],
            DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
            DataType::Dictionary(_, value) => vec![value],
            DataType::RunEndEncoded(ends, values) => vec![ends.data_type(), values.data_type()],
            _ => Vec::new(),
        };
        let children = data
            .child_data()
            .iter()
            .cloned()
            .zip(child_types)
            .map(|(child, to)| reinterpret(child, to))
            .collect();
        // SAFETY: the types differ only where `saved_schema` swaps a type for
        // an integer of its width, which has the same layout. Any bits are
        // valid for both.
        unsafe {
            data.into_builder()
                .data_type(to.clone())
                .child_data(children)
                .build_unchecked()
        }
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Arc::clone(column)
            } else {
                make_array(reinterpret(column.to_data(), field.data_type()))
            }
        })
        .collect();
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{Fields, Int32Type, IntervalUnit, i256};

    fn round_trip(values: &ArrayRef) -> Result<ArrayRef> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            values.data_type().clone(),
            true,
        )]));
        let rows = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(values)])?;
        let json = to_json(&rows)?;
        let decoded = decode(&schema, json.iter().map(Vec::as_slice))?;
        Ok(Arc::clone(decoded.column(0)))
    }

    fn check(data_type: DataType) -> Result<()> {
        let spec = NamespaceSpec {
            name: "rows".into(),
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", data_type, false),
            ])),
            key: vec!["id".into()],
            versioned: false,
            range_column: None,
        };
        check_types("tokens", &spec)
    }

    fn item(data_type: &DataType) -> FieldRef {
        Arc::new(Field::new("item", data_type.clone(), true))
    }

    #[test]
    fn accepted_types_read_back_the_same() {
        const SECONDS: i64 = 1_700_000_000;
        let ints = Int32Array::from(vec![Some(1), None, Some(-3)]);
        let floats = Float64Array::from(vec![Some(f64::NAN), None, Some(-0.0)]);
        let offsets = OffsetBuffer::from_lengths([2, 1]);
        let list = |values: ArrayRef| -> ArrayRef {
            Arc::new(ListArray::new(
                item(values.data_type()),
                offsets.clone(),
                values,
                None,
            ))
        };
        let mut map = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
        map.keys().append_value("nan");
        map.values().append_value(f64::NAN);
        map.append(true).unwrap();
        map.append(false).unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(NullArray::new(2)),
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            Arc::new(ints.clone()),
            Arc::new(UInt64Array::from(vec![u64::MAX])),
            arrow::compute::cast(&floats, &DataType::Float16).unwrap(),
            Arc::new(Float32Array::from(vec![f32::NAN, f32::NEG_INFINITY, 0.1])),
            Arc::new(floats.clone()),
            Arc::new(
                Decimal128Array::from(vec![-(10_i128.pow(37)), 1])
                    .with_precision_and_scale(38, 18)
                    .unwrap(),
            ),
            Arc::new(
                Decimal256Array::from(vec![i256::from_i128(-1), i256::from_i128(7)])
                    .with_precision_and_scale(76, 0)
                    .unwrap(),
            ),
            Arc::new(StringArray::from(vec!["", "a\n\"\u{0}\u{1F600}"])),
            Arc::new(LargeStringArray::from(vec!["large"])),
            Arc::new(StringViewArray::from(vec!["short", "longer than inline"])),
            Arc::new(BinaryArray::from_vec(vec![b"", &[0, 255]])),
            Arc::new(LargeBinaryArray::from_vec(vec![&[0, 255]])),
            Arc::new(BinaryViewArray::from_iter_values([[7_u8; 20]])),
            Arc::new(FixedSizeBinaryArray::try_from_iter([[1_u8, 2, 3]].iter()).unwrap()),
            Arc::new(Date32Array::from(vec![-1, 19_000])),
            Arc::new(Date64Array::from(vec![SECONDS * 1000 + 1])),
            Arc::new(Time32SecondArray::from(vec![86_399])),
            Arc::new(Time32MillisecondArray::from(vec![86_399_999])),
            Arc::new(Time64MicrosecondArray::from(vec![86_399_999_999])),
            Arc::new(Time64NanosecondArray::from(vec![86_399_999_999_999])),
            Arc::new(TimestampSecondArray::from(vec![SECONDS, -1])),
            Arc::new(TimestampMillisecondArray::from(vec![SECONDS * 1000 + 1])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                SECONDS * 1_000_000 + 1,
            ])),
            Arc::new(TimestampNanosecondArray::from(vec![
                SECONDS * 1_000_000_000 + 1,
            ])),
            Arc::new(
                TimestampMillisecondArray::from(vec![SECONDS * 1000 + 1]).with_timezone("+05:30"),
            ),
            Arc::new(TimestampSecondArray::from(vec![SECONDS]).with_timezone("UTC")),
            Arc::new(DurationSecondArray::from(vec![SECONDS, -1])),
            Arc::new(DurationMillisecondArray::from(vec![1_001])),
            Arc::new(DurationMicrosecondArray::from(vec![-1_001])),
            Arc::new(DurationNanosecondArray::from(vec![1_001])),
            list(Arc::new(ints.clone())),
            list(Arc::new(floats.clone())),
            list(Arc::new(StructArray::from(vec![(
                item(&DataType::Float64),
                Arc::new(floats.clone()) as ArrayRef,
            )]))),
            Arc::new(FixedSizeListArray::new(
                item(&DataType::Float64),
                3,
                Arc::new(floats.clone()),
                None,
            )),
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
                None,
                Some(vec![]),
            ])),
            Arc::new(map.finish()),
            Arc::new(
                ["a", "b", "a"]
                    .into_iter()
                    .collect::<DictionaryArray<Int32Type>>(),
            ),
        ];
        for column in columns {
            let data_type = column.data_type().clone();
            check(data_type.clone()).unwrap();
            let read = round_trip(&column).unwrap_or_else(|e| panic!("{data_type}: {e}"));
            assert_eq!(&read, &column, "{data_type}");
        }
    }

    #[test]
    fn types_that_cannot_be_read_back_are_rejected_with_their_column() {
        let interval = DataType::Interval(IntervalUnit::MonthDayNano);
        let entries = |key| {
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("keys", key, false),
                    Field::new("values", DataType::Int64, true),
                ])),
                false,
            ))
        };
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        for data_type in [
            interval.clone(),
            DataType::List(item(&interval)),
            DataType::List(item(&dictionary)),
            DataType::Map(entries(DataType::Int64), false),
        ] {
            let err = check(data_type.clone()).unwrap_err().to_string();
            assert!(
                err.contains("table 'tokens': column 'v'") && err.contains(&data_type.to_string()),
                "{err}"
            );
        }
    }
}
