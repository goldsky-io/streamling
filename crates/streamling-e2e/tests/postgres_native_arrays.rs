//! `native_arrays` Postgres sink option e2e tests.
//!
//! Mirror creates an `ARRAY<T>` column as a native Postgres array
//! (`text[]`, `bigint[]`). A pipeline migrated from Mirror writes into that
//! table, so with `native_arrays: true` the sink must write native arrays
//! there and create them for a new table; with the flag off a list column
//! stays `JSONB`.

use serde::Serialize;
use sqlx::FromRow;
use streamling_e2e::{init_tracing, PipelineOpts, TestContext};

const SCHEMA: &str = r#"{
    "type": "record",
    "name": "ArrayRow",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "hashes", "type": ["null", {"type": "array", "items": ["null", "string"]}]},
        {"name": "logs", "type": ["null", {"type": "array", "items": ["null", "long"]}]}
    ]
}"#;

#[derive(Debug, Clone, PartialEq, Serialize, FromRow)]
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
    ctx.kafka
        .register_schema(SCHEMA)
        .await
        .expect("register schema");
    ctx.kafka
        .produce_avro_records(&rows())
        .await
        .expect("produce rows");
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
             AND attname IN ('hashes', 'logs') ORDER BY attname"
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

#[tokio::test]
async fn postgres_native_arrays_write_into_mirror_created_table() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_rows(&ctx).await;
    // The table as Mirror creates it.
    ctx.postgres
        .execute(
            "CREATE TABLE public.mirror_arrays \
             (id bigint PRIMARY KEY, hashes text ARRAY, logs bigint ARRAY)",
        )
        .await
        .unwrap();

    run_sink(&ctx, "mirror_arrays", true).await;

    assert_eq!(read_rows(&ctx, "mirror_arrays").await, written_rows());
}

#[tokio::test]
async fn postgres_native_arrays_create_array_columns() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_rows(&ctx).await;

    run_sink(&ctx, "native_arrays", true).await;

    assert_eq!(
        column_types(&ctx, "native_arrays").await,
        vec![
            ("hashes".to_string(), "text[]".to_string()),
            ("logs".to_string(), "bigint[]".to_string()),
        ]
    );
    assert_eq!(read_rows(&ctx, "native_arrays").await, written_rows());
}

#[tokio::test]
async fn postgres_lists_stay_jsonb_without_native_arrays() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_rows(&ctx).await;

    run_sink(&ctx, "jsonb_arrays", false).await;

    assert_eq!(
        column_types(&ctx, "jsonb_arrays").await,
        vec![
            ("hashes".to_string(), "jsonb".to_string()),
            ("logs".to_string(), "jsonb".to_string()),
        ]
    );
}
