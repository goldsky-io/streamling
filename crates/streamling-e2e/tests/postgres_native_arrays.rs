//! `native_arrays` Postgres sink option e2e tests.
//!
//! Mirror creates an `ARRAY<T>` column as a native Postgres array
//! (`text[]`, `bigint[]`, `bytea[]`, `timestamp[]`, `numeric[]`, `date[]`).
//! A pipeline migrated from Mirror writes into that table, so with
//! `native_arrays: true` the sink must write native arrays there and create
//! them for a new table; with the flag off a list column stays `JSONB`.

use apache_avro::types::Value;
use apache_avro::Decimal;
use sqlx::FromRow;
use streamling_e2e::{init_tracing, PipelineOpts, TestContext};

const SCHEMA: &str = r#"{
    "type": "record",
    "name": "ArrayRow",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "hashes", "type": ["null", {"type": "array", "items": ["null", "string"]}]},
        {"name": "logs", "type": ["null", {"type": "array", "items": ["null", "long"]}]},
        {"name": "blobs", "type": ["null", {"type": "array", "items": ["null", "bytes"]}]},
        {"name": "times", "type": ["null", {"type": "array", "items": ["null",
            {"type": "long", "logicalType": "timestamp-millis"}]}]},
        {"name": "amounts", "type": ["null", {"type": "array", "items": ["null",
            {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}]}]},
        {"name": "days", "type": ["null", {"type": "array", "items": ["null",
            {"type": "int", "logicalType": "date"}]}]}
    ]
}"#;

/// The array columns, in name order.
const ARRAY_COLUMNS: [&str; 6] = ["amounts", "blobs", "days", "hashes", "logs", "times"];

/// The `hashes` and `logs` columns, which sqlx decodes as Rust arrays.
#[derive(Debug, Clone, PartialEq, FromRow)]
struct ArrayRow {
    id: i64,
    hashes: Option<Vec<Option<String>>>,
    logs: Option<Vec<Option<i64>>>,
}

fn rows() -> Vec<ArrayRow> {
    let text = |items: &[Option<&str>]| Some(items.iter().map(|s| s.map(String::from)).collect());
    vec![
        ArrayRow {
            id: 1,
            hashes: text(&[
                Some("0x01"),
                Some("a,b"),
                Some("{x}"),
                Some(r#"say "hi""#),
                Some(r"back\slash"),
                Some("NULL"),
                Some(""),
                Some("  padded  "),
                None,
            ]),
            logs: Some(vec![Some(1), Some(-2), None]),
        },
        ArrayRow {
            id: 2,
            hashes: None,
            logs: Some(vec![]),
        },
        ArrayRow {
            id: 3,
            hashes: text(&[]),
            logs: None,
        },
    ]
}

/// An optional Avro array of optional items.
fn avro_list<T>(items: &Option<Vec<Option<T>>>, value: impl Fn(&T) -> Value) -> Value {
    let nullable = |item: Option<Value>| match item {
        Some(item) => Value::Union(1, Box::new(item)),
        None => Value::Union(0, Box::new(Value::Null)),
    };
    nullable(items.as_ref().map(|items| {
        Value::Array(
            items
                .iter()
                .map(|item| nullable(item.as_ref().map(&value)))
                .collect(),
        )
    }))
}

/// Each row of `rows()` as an Avro record. Row 1 also carries one element
/// list per Postgres input format the sink writes: `bytea` (`\x` prefix),
/// `timestamp` (UTC text, pre-1970 included), `numeric` (fractional trailing
/// zeros dropped) and `date` (a BC day).
fn avro_rows() -> Vec<Value> {
    rows()
        .into_iter()
        .map(|row| {
            let first = row.id == 1;
            let blobs = first.then(|| vec![Some(vec![0x01u8, 0xab]), Some(vec![]), None]);
            let times = first.then(|| vec![Some(1_700_000_000_123i64), Some(-1_500), None]);
            // Unscaled at scale 2: 123.40, 100.00, -0.50.
            let amounts = first.then(|| vec![Some(12_340i64), Some(10_000), Some(-50), None]);
            // 0001-12-31 BC (the day before 0001-01-01), 1970-01-01.
            let days = first.then(|| vec![Some(-719_163i32), Some(0), None]);
            Value::Record(vec![
                ("id".into(), Value::Long(row.id)),
                (
                    "hashes".into(),
                    avro_list(&row.hashes, |s| Value::String(s.clone())),
                ),
                ("logs".into(), avro_list(&row.logs, |n| Value::Long(*n))),
                (
                    "blobs".into(),
                    avro_list(&blobs, |b| Value::Bytes(b.clone())),
                ),
                (
                    "times".into(),
                    avro_list(&times, |ms| Value::TimestampMillis(*ms)),
                ),
                (
                    "amounts".into(),
                    avro_list(&amounts, |n| {
                        Value::Decimal(Decimal::from(n.to_be_bytes().to_vec()))
                    }),
                ),
                ("days".into(), avro_list(&days, |d| Value::Date(*d))),
            ])
        })
        .collect()
}

/// `blobs`, `times`, `amounts` and `days` of each written row, as Postgres
/// array text: a null list is `{}`, as Mirror writes it.
fn written_element_texts() -> Vec<Vec<String>> {
    let empty = || vec!["{}".to_string(); 4];
    vec![
        vec![
            r#"{"\\x01ab","\\x",NULL}"#.to_string(),
            r#"{"2023-11-14 22:13:20.123","1969-12-31 23:59:58.5",NULL}"#.to_string(),
            "{123.4,100,-0.5,NULL}".to_string(),
            r#"{"0001-12-31 BC",1970-01-01,NULL}"#.to_string(),
        ],
        empty(),
        empty(),
    ]
}

/// `rows()` as Mirror writes them: a null list becomes `{}`.
fn written_rows() -> Vec<ArrayRow> {
    rows()
        .into_iter()
        .map(|row| ArrayRow {
            hashes: row.hashes.or(Some(vec![])),
            logs: row.logs.or(Some(vec![])),
            ..row
        })
        .collect()
}

fn opts() -> PipelineOpts {
    PipelineOpts::new()
        .timeout(std::time::Duration::from_secs(60))
        .env("STREAMLING__PLUGIN__PATH", "")
        .env("STREAMLING__PLUGIN__PREPROCESSOR_IDS", "")
        .env("STREAMLING__PLUGIN__SIDE_OUTPUT_IDS", "")
        .record_limit(rows().len() as u64)
}

async fn produce_rows(ctx: &TestContext) {
    for row in avro_rows() {
        ctx.kafka
            .produce_avro_value(SCHEMA, row)
            .await
            .expect("produce row");
    }
}

async fn run_sink(ctx: &TestContext, table: &str, native_arrays: bool) {
    let yaml = format!(
        r#"
sources:
  src:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id
transforms: {{}}
sinks:
  out:
    type: postgres
    from: src
    table: {table}
    schema: public
    primary_key: id
    on_conflict: update
    native_arrays: {native_arrays}
"#,
        topic = ctx.kafka_topic
    );
    let status = ctx.run_pipeline_with_opts(&yaml, opts()).await.unwrap();
    assert!(status.success(), "{table} pipeline should succeed");
}

#[derive(Debug, FromRow)]
struct ColumnType {
    attname: String,
    t: String,
}

async fn column_types(ctx: &TestContext, table: &str) -> Vec<(String, String)> {
    let types: Vec<ColumnType> = ctx
        .postgres
        .query(&format!(
            "SELECT attname::text AS attname, format_type(atttypid, atttypmod) AS t \
             FROM pg_attribute WHERE attrelid = 'public.{table}'::regclass \
             AND attname = ANY('{{{}}}') ORDER BY attname",
            ARRAY_COLUMNS.join(",")
        ))
        .await
        .unwrap();
    types.into_iter().map(|c| (c.attname, c.t)).collect()
}

async fn read_rows(ctx: &TestContext, table: &str) -> Vec<ArrayRow> {
    ctx.postgres
        .query(&format!(
            "SELECT id, hashes, logs FROM public.{table} ORDER BY id"
        ))
        .await
        .unwrap()
}

/// The element-format columns read back as Postgres array text, so a wrong
/// element escape shows as a string diff (or fails the insert cast).
async fn read_element_texts(ctx: &TestContext, table: &str) -> Vec<Vec<String>> {
    ctx.postgres
        .query_rows_as_text(&format!(
            "SELECT blobs::text, times::text, amounts::text, days::text \
             FROM public.{table} ORDER BY id"
        ))
        .await
        .unwrap()
}

fn typed(types: [&str; 6]) -> Vec<(String, String)> {
    ARRAY_COLUMNS
        .iter()
        .zip(types)
        .map(|(column, t)| (column.to_string(), t.to_string()))
        .collect()
}

#[tokio::test]
async fn postgres_native_arrays_write_into_mirror_created_table() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_rows(&ctx).await;
    // The table as Mirror creates it.
    ctx.postgres
        .execute(
            "CREATE TABLE public.mirror_arrays \
             (id bigint PRIMARY KEY, hashes text ARRAY, logs bigint ARRAY, \
             blobs bytea ARRAY, times timestamp ARRAY, amounts numeric ARRAY, \
             days date ARRAY)",
        )
        .await
        .unwrap();

    run_sink(&ctx, "mirror_arrays", true).await;

    assert_eq!(read_rows(&ctx, "mirror_arrays").await, written_rows());
    assert_eq!(
        read_element_texts(&ctx, "mirror_arrays").await,
        written_element_texts()
    );
}

#[tokio::test]
async fn postgres_native_arrays_create_array_columns() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_rows(&ctx).await;

    run_sink(&ctx, "native_arrays", true).await;

    assert_eq!(
        column_types(&ctx, "native_arrays").await,
        typed([
            "numeric[]",
            "bytea[]",
            "date[]",
            "text[]",
            "bigint[]",
            "timestamp without time zone[]",
        ])
    );
    assert_eq!(read_rows(&ctx, "native_arrays").await, written_rows());
    assert_eq!(
        read_element_texts(&ctx, "native_arrays").await,
        written_element_texts()
    );
}

#[tokio::test]
async fn postgres_lists_stay_jsonb_without_native_arrays() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_rows(&ctx).await;

    run_sink(&ctx, "jsonb_arrays", false).await;

    assert_eq!(
        column_types(&ctx, "jsonb_arrays").await,
        typed(["jsonb"; 6])
    );
}
