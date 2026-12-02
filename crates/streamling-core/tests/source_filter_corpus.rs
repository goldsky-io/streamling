//! Pins the rows each shape in `fixtures/source_filter_corpus.tsv` selects as
//! a kafka source `filter` planned by `SessionManager::plan_source_filter`.
//!
//! Fixture columns, tab-separated:
//! - expected: selected ids (`-` for none), or `rejected` when planning fails.
//! - before: the result of the kafka filter path before 283345f1
//!   (`create_logical_expr` + `create_physical_expr`) on the same batch: `=`
//!   when identical, else `rejected`, `runtime-error` or `non-boolean`.
//! - check: `sql` also compares with a SQL `WHERE`; `lossy-cast` is a rounding
//!   cast SQL's optimizer unwraps and answers differently; `alias` and `-`
//!   (rejected) are not valid in a `WHERE`.
//! - filter: the filter text.
use arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int32Array, Int64Array,
    ListBuilder, StringArray, StringBuilder, StructArray, TimestampMillisecondArray, UInt64Array,
};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion::datasource::MemTable;
use std::sync::Arc;
use streamling_common::types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType};
use streamling_core::dynamic_table::DynamicTableRegistry;
use streamling_core::session::SessionManager;

const CORPUS: &str = include_str!("fixtures/source_filter_corpus.tsv");

fn session() -> SessionManager {
    SessionManager::new(8192, 10, DynamicTableRegistry::new(), 1).unwrap()
}

fn decimal_arb(name: &str, scale: u32, values: &[Option<&str>]) -> ArrayRef {
    let mut builder =
        DecimalArbArrayBuilder::with_capacity(values.len(), name, 100, scale).unwrap();
    for value in values {
        match value {
            Some(value) => builder.append_str(value).unwrap(),
            None => builder.append_null(),
        }
    }
    Arc::new(builder.finish().into_inner().0)
}

/// Six rows of a CDC topic: payload columns beside `_gs_op` and the kafka
/// metadata columns a kafka source appends.
fn batch() -> RecordBatch {
    let meta_fields = Fields::from(vec![
        Field::new("chain", DataType::Utf8, true),
        Field::new("block", DataType::Int64, true),
    ]);
    let meta = StructArray::new(
        meta_fields.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                Some("eth"),
                Some("base"),
                Some("eth"),
                None,
                Some("arb"),
                Some("base"),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(100),
                Some(200),
                None,
                Some(400),
                Some(500),
                Some(600),
            ])),
        ],
        None,
    );
    let mut tags = ListBuilder::new(StringBuilder::new());
    for row in [
        Some(vec!["dex", "swap"]),
        Some(vec!["nft"]),
        Some(vec![]),
        None,
        Some(vec!["dex", "lp", "swap"]),
        Some(vec!["bridge"]),
    ] {
        match row {
            Some(values) => {
                for value in values {
                    tags.values().append_value(value);
                }
                tags.append(true);
            }
            None => tags.append(false),
        }
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("_gs_op", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("address", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, true),
        Field::new("meta", DataType::Struct(meta_fields), true),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        ),
        Field::new("from", DataType::Utf8, true),
        Field::new("Mixed Case", DataType::Int64, true),
        Field::new("block_number", DataType::Int64, false),
        Field::new("log_index", DataType::Int32, true),
        Field::new("nonce", DataType::UInt64, false),
        Field::new("gas_price", DataType::Float64, true),
        Field::new("amount", DataType::Decimal128(38, 2), false),
        DecimalArbType::field("value", 100, 0, false).unwrap(),
        DecimalArbType::field("price", 100, 18, true).unwrap(),
        Field::new("is_active", DataType::Boolean, true),
        Field::new("__kafka_partition", DataType::Int32, false),
        Field::new("__kafka_offset", DataType::Int64, false),
        Field::new(
            "__kafka_timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])),
        Arc::new(StringArray::from(vec!["c", "u", "d", "r", "c", "u"])),
        Arc::new(StringArray::from(vec![
            Some("Alpha"),
            None,
            Some("beta"),
            Some("Gamma"),
            Some(""),
            Some("delta_1"),
        ])),
        Arc::new(StringArray::from(vec![
            "0xabc123", "0xABC456", "0xdef789", "0x000000", "abc", "0xabcdef",
        ])),
        Arc::new(StringArray::from(vec![
            Some(r#"{"type":"swap","amount":5,"user":{"id":"u1"}}"#),
            Some(r#"{"type":"mint","amount":0}"#),
            Some("not json"),
            None,
            Some(r#"{"type":"swap","amount":12.5,"user":{"id":"u2"}}"#),
            Some(r#"{"type":"burn"}"#),
        ])),
        Arc::new(meta),
        Arc::new(tags.finish()),
        Arc::new(StringArray::from(vec![
            Some("0x1"),
            Some("0x2"),
            None,
            Some("0x1"),
            Some("0x3"),
            Some("0x2"),
        ])),
        Arc::new(Int64Array::from(vec![
            Some(1),
            Some(-2),
            Some(3),
            None,
            Some(5),
            Some(0),
        ])),
        Arc::new(Int64Array::from(vec![
            100,
            200,
            300,
            400,
            500,
            9_007_199_254_740_993,
        ])),
        Arc::new(Int32Array::from(vec![
            Some(0),
            Some(1),
            Some(2),
            None,
            Some(4),
            Some(5),
        ])),
        Arc::new(UInt64Array::from(vec![0, 1, u64::MAX, 3, 4, 5])),
        Arc::new(Float64Array::from(vec![
            Some(1.5),
            Some(2.0),
            None,
            Some(f64::NAN),
            Some(-0.5),
            Some(1e20),
        ])),
        Arc::new(
            Decimal128Array::from(vec![100, 250, 0, 399, -150, 1_000_000])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ),
        decimal_arb(
            "value",
            0,
            &[
                Some("1000"),
                Some("0"),
                Some(
                    "115792089237316195423570985008687907853269984665640564039457584007913129639935",
                ),
                Some("2"),
                Some("-7"),
                Some("1000000000000000000"),
            ],
        ),
        decimal_arb(
            "price",
            18,
            &[
                Some("2"),
                None,
                Some("1.5"),
                Some("3"),
                Some("0.000000000000000001"),
                Some("-2.25"),
            ],
        ),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            Some(true),
        ])),
        Arc::new(Int32Array::from(vec![0, 1, 2, 0, 1, 2])),
        Arc::new(Int64Array::from(vec![10, 11, 12, 13, 14, 15])),
        Arc::new(TimestampMillisecondArray::from(vec![
            1_577_836_800_000,
            1_700_000_000_000,
            -1,
            4_102_444_800_000,
            1_700_000_000_001,
            1_600_000_000_000,
        ])),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

/// The ids `filter` selects from `batch`, joined by `,` (`-` for none), or
/// `rejected` when the filter does not plan.
fn source_outcome(batch: &RecordBatch, filter: &str) -> String {
    let predicate = match session().plan_source_filter(filter, &batch.schema()) {
        Ok(predicate) => predicate,
        Err(_) => return "rejected".to_string(),
    };
    let mask = match predicate
        .evaluate(batch)
        .and_then(|mask| mask.into_array(batch.num_rows()))
    {
        Ok(mask) => mask,
        Err(e) => return format!("runtime error: {e}"),
    };
    let Some(mask) = mask.as_any().downcast_ref::<BooleanArray>() else {
        return format!("non-boolean mask: {}", mask.data_type());
    };
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    join_ids(
        (0..batch.num_rows())
            .filter(|&row| mask.is_valid(row) && mask.value(row))
            .map(|row| ids.value(row).to_string())
            .collect(),
    )
}

async fn sql_outcome(batch: &RecordBatch, filter: &str) -> String {
    let sm = session();
    let table = MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).unwrap();
    sm.register_table("events", Arc::new(table)).unwrap();
    let plan = sm
        .create_logical_plan(format!("SELECT id FROM events WHERE {filter}"))
        .await
        .unwrap_or_else(|e| panic!("{filter}: {e}"));
    let mut ids = Vec::new();
    for batch in sm.new_df(plan).collect().await.unwrap() {
        let column = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        ids.extend(column.iter().flatten().map(str::to_string));
    }
    ids.sort();
    join_ids(ids)
}

fn join_ids(ids: Vec<String>) -> String {
    if ids.is_empty() {
        "-".to_string()
    } else {
        ids.join(",")
    }
}

#[tokio::test]
async fn corpus_filters_select_the_pinned_rows() {
    let batch = batch();
    let mut failures = Vec::new();
    let mut shapes = 0;
    for line in CORPUS
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let [expected, _before, check, filter] = line.splitn(4, '\t').collect::<Vec<_>>()[..]
        else {
            panic!("malformed corpus line: {line}");
        };
        shapes += 1;
        let source = source_outcome(&batch, filter);
        if source != expected {
            failures.push(format!("{filter}: source {source}, pinned {expected}"));
        }
        if check == "sql" {
            let sql = sql_outcome(&batch, filter).await;
            if sql != expected {
                failures.push(format!("{filter}: sql {sql}, pinned {expected}"));
            }
        }
    }
    assert!(shapes >= 130, "corpus has {shapes} shapes");
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
