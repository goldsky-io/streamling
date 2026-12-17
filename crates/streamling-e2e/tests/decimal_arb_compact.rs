//! `compact_decimals` sink option e2e tests.
//!
//! Subgraph CDC topics carry graph-node `BigInt` / `BigDecimal` as Avro
//! `decimal(100, 18)`, so every value arrives at scale 18 (`5` →
//! `5.000000000000000000`). With `compact_decimals: true` the Postgres,
//! webhook, Kafka (JSON) and ClickHouse sinks write the shortest form, as
//! Mirror sinks do. Each test checks the default (flag off) is unchanged where
//! the same sink is cheap to run twice.

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message};
use serde::Deserialize;
use sqlx::FromRow;
use streamling_e2e::resources::WebhookResource;
use streamling_e2e::{init_tracing, PipelineOpts, TestContext, TestContextOptions};

/// `(id, unscaled at scale 18, compact text)`.
const CASES: [(i64, &str, &str); 4] = [
    (1, "5000000000000000000", "5"),
    (2, "1500000000000000000", "1.5"),
    (3, "123456789012345678", "0.123456789012345678"),
    (4, "1000000000000000000000", "1000"),
];

const SCHEMA: &str = r#"{
    "type": "record",
    "name": "Amt",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 100, "scale": 18}}
    ]
}"#;

fn base_opts() -> PipelineOpts {
    PipelineOpts::new()
        .timeout(std::time::Duration::from_secs(60))
        .env("STREAMLING__PLUGIN__PATH", "")
        .env("STREAMLING__PLUGIN__PREPROCESSOR_IDS", "")
        .env("STREAMLING__PLUGIN__SIDE_OUTPUT_IDS", "")
}

async fn produce_cases(ctx: &TestContext) {
    for (id, unscaled, _) in CASES {
        ctx.kafka
            .produce_decimal_record(SCHEMA, id, "amount", unscaled)
            .await
            .expect("produce decimal record");
    }
}

/// One Kafka source `src` and one sink, given as YAML lines under `sinks.out`.
fn pipeline(topic: &str, sink: &str) -> String {
    format!(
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
{sink}
"#
    )
}

fn compact_texts() -> Vec<String> {
    CASES.iter().map(|(_, _, t)| t.to_string()).collect()
}

#[derive(Debug, FromRow, Deserialize)]
struct IdText {
    #[allow(dead_code)]
    id: i64,
    t: String,
}

#[tokio::test]
async fn postgres_compact_decimals_creates_numeric_and_writes_shortest_form() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_cases(&ctx).await;

    for (table, compact) in [("amounts_compact", true), ("amounts_default", false)] {
        let yaml = pipeline(
            &ctx.kafka_topic,
            &format!(
                "    type: postgres\n    from: src\n    table: {table}\n    schema: public\n    primary_key: id\n    on_conflict: update\n    compact_decimals: {compact}"
            ),
        );
        let status = ctx
            .run_pipeline_with_opts(&yaml, base_opts().record_limit(CASES.len() as u64))
            .await
            .unwrap();
        assert!(status.success(), "{table} pipeline should succeed");
    }

    let column_type = |table: &'static str| {
        format!(
            "SELECT 0::bigint AS id, format_type(atttypid, atttypmod) AS t FROM pg_attribute \
             WHERE attrelid = 'public.{table}'::regclass AND attname = 'amount'"
        )
    };
    let compact_type: Vec<IdText> = ctx
        .postgres
        .query(&column_type("amounts_compact"))
        .await
        .unwrap();
    assert_eq!(
        compact_type[0].t, "numeric",
        "compact sink creates unconstrained NUMERIC"
    );
    let default_type: Vec<IdText> = ctx
        .postgres
        .query(&column_type("amounts_default"))
        .await
        .unwrap();
    assert_eq!(
        default_type[0].t, "numeric(100,18)",
        "default keeps the declared type"
    );

    let compact: Vec<IdText> = ctx
        .postgres
        .query("SELECT id, amount::text AS t FROM public.amounts_compact ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        compact.into_iter().map(|r| r.t).collect::<Vec<_>>(),
        compact_texts()
    );

    let default: Vec<IdText> = ctx
        .postgres
        .query("SELECT id, amount::text AS t FROM public.amounts_default ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        default[0].t, "5.000000000000000000",
        "default output is unchanged"
    );
}

#[tokio::test]
async fn postgres_compact_decimals_applies_to_nested_decimal_arb() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_cases(&ctx).await;

    let yaml = format!(
        r#"
sources:
  src:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  t:
    type: sql
    sql: "SELECT id, named_struct('amount', amount) AS s FROM src"
    primary_key: id
sinks:
  out:
    type: postgres
    from: t
    table: nested_compact
    schema: public
    primary_key: id
    on_conflict: update
    compact_decimals: true
"#,
        topic = ctx.kafka_topic
    );
    let status = ctx
        .run_pipeline_with_opts(&yaml, base_opts().record_limit(CASES.len() as u64))
        .await
        .unwrap();
    assert!(status.success(), "nested pipeline should succeed");

    let rows: Vec<IdText> = ctx
        .postgres
        .query("SELECT id, s->>'amount' AS t FROM public.nested_compact ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows.into_iter().map(|r| r.t).collect::<Vec<_>>(),
        compact_texts()
    );
}

#[tokio::test]
async fn webhook_compact_decimals_sends_shortest_form_as_string() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    let webhook = WebhookResource::new().await.unwrap();
    produce_cases(&ctx).await;

    let yaml = pipeline(
        &ctx.kafka_topic,
        &format!(
            "    type: webhook\n    from: src\n    url: {}\n    compact_decimals: true",
            webhook.webhook_url()
        ),
    );
    let status = ctx
        .run_pipeline_with_opts(&yaml, base_opts().record_limit(CASES.len() as u64))
        .await
        .unwrap();
    assert!(status.success(), "webhook pipeline should succeed");
    // Rows are batched, so all cases may arrive in one request.
    assert!(
        webhook
            .wait_for_requests(1, std::time::Duration::from_secs(10))
            .await
    );

    let blob = serde_json::to_string(&webhook.get_request_bodies_as_json()).unwrap();
    for (_, _, text) in CASES {
        assert!(
            blob.contains(&format!(r#""amount":"{text}""#)),
            "webhook body must carry \"{text}\" as a JSON string, got: {blob}"
        );
    }
    assert!(
        !blob.contains("5.000000000000000000"),
        "no padded value: {blob}"
    );
}

#[tokio::test]
async fn kafka_json_compact_decimals_writes_shortest_form() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_cases(&ctx).await;
    let out_topic = ctx.create_kafka_topic("compact_json").await.unwrap();

    let yaml = pipeline(
        &ctx.kafka_topic,
        &format!(
            "    type: kafka\n    from: src\n    topic: {}\n    topic_partitions: 1\n    data_format: json\n    primary_key: id\n    compact_decimals: true",
            out_topic.topic
        ),
    );
    let status = ctx
        .run_pipeline_with_opts(&yaml, base_opts().record_limit(CASES.len() as u64))
        .await
        .unwrap();
    assert!(status.success(), "kafka json pipeline should succeed");

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &ctx.config.kafka_broker)
        .set("group.id", format!("compact-{}", ctx.test_id))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    consumer.subscribe(&[out_topic.topic.as_str()]).unwrap();
    let mut amounts = Vec::new();
    while amounts.len() < CASES.len() {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(20), consumer.recv())
            .await
            .expect("timed out reading the json topic")
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(msg.payload().unwrap()).unwrap();
        amounts.push((
            body["id"].as_i64().unwrap(),
            body["amount"].as_str().unwrap().to_string(),
        ));
    }
    amounts.sort();
    assert_eq!(
        amounts.into_iter().map(|(_, a)| a).collect::<Vec<_>>(),
        compact_texts()
    );
}

#[tokio::test]
async fn kafka_avro_rejects_compact_decimals() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    produce_cases(&ctx).await;
    let out_topic = ctx.create_kafka_topic("compact_avro").await.unwrap();

    let yaml = pipeline(
        &ctx.kafka_topic,
        &format!(
            "    type: kafka\n    from: src\n    topic: {}\n    data_format: avro\n    primary_key: id\n    compact_decimals: true",
            out_topic.topic
        ),
    );
    let out = ctx
        .run_pipeline_raw(&yaml, base_opts().record_limit(1))
        .await
        .unwrap();
    assert!(
        !out.status.success(),
        "avro + compact_decimals must fail config load"
    );
    assert!(
        out.stderr
            .contains("compact_decimals applies to data_format json only")
            || out
                .stdout
                .contains("compact_decimals applies to data_format json only"),
        "stdout:\n{}\nstderr:\n{}",
        out.stdout,
        out.stderr
    );
}

#[derive(clickhouse::Row, Deserialize)]
struct ChIdAmount {
    #[allow(dead_code)]
    id: i64,
    amount: String,
}

fn clickhouse_opts(ctx: &TestContext, record_limit: u64) -> PipelineOpts {
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");
    base_opts()
        .record_limit(record_limit)
        .env(
            "STREAMLING__CLICKHOUSE_SINK__URL",
            ctx.config.clickhouse_url.clone(),
        )
        .env(
            "STREAMLING__CLICKHOUSE_SINK__DATABASE",
            clickhouse.database.clone(),
        )
        .env("STREAMLING__CLICKHOUSE_SINK__USER", "default")
        .env("STREAMLING__CLICKHOUSE_SINK__PASSWORD", "")
}

fn clickhouse_sink(table: &str) -> String {
    format!(
        "    type: clickhouse\n    from: src\n    table: {table}\n    primary_key: id\n    compact_decimals: true"
    )
}

#[tokio::test]
async fn clickhouse_compact_decimals_maps_wide_decimal_to_decimal_76() {
    init_tracing();
    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .unwrap();
    produce_cases(&ctx).await;

    let yaml = pipeline(&ctx.kafka_topic, &clickhouse_sink("amounts_compact"));
    let out = ctx
        .run_pipeline_raw(&yaml, clickhouse_opts(&ctx, CASES.len() as u64))
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "decimal(100,18) with compact_decimals should load without coerce_to. stdout:\n{}\nstderr:\n{}",
        out.stdout,
        out.stderr
    );

    let clickhouse = ctx.clickhouse.as_ref().unwrap();
    let columns = clickhouse
        .get_column_types("amounts_compact")
        .await
        .unwrap();
    let amount_type = &columns.iter().find(|(n, _)| n == "amount").unwrap().1;
    assert_eq!(amount_type, "Decimal(76, 18)");

    let rows = clickhouse
        .query::<ChIdAmount>(
            "SELECT id, toString(amount) AS amount FROM amounts_compact ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        rows.into_iter().map(|r| r.amount).collect::<Vec<_>>(),
        compact_texts()
    );
}

#[tokio::test]
async fn clickhouse_compact_decimals_fails_on_value_wider_than_decimal_76() {
    init_tracing();
    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .unwrap();
    // 59 integer digits at scale 18: fits decimal(100, 18), not Decimal(76, 18).
    let unscaled = format!("1{}", "0".repeat(58 + 18));
    ctx.kafka
        .produce_decimal_record(SCHEMA, 1, "amount", &unscaled)
        .await
        .unwrap();

    let yaml = pipeline(&ctx.kafka_topic, &clickhouse_sink("amounts_too_wide"));
    let out = ctx
        .run_pipeline_raw(
            &yaml,
            clickhouse_opts(&ctx, 1).timeout(std::time::Duration::from_secs(120)),
        )
        .await
        .unwrap();
    assert!(
        !out.status.success(),
        "a value that does not fit Decimal(76, 18) must fail, not truncate. stdout:\n{}\nstderr:\n{}",
        out.stdout,
        out.stderr
    );
    let clickhouse = ctx.clickhouse.as_ref().unwrap();
    let written = clickhouse
        .count("SELECT count() FROM amounts_too_wide")
        .await
        .unwrap_or(0);
    assert_eq!(written, 0, "no truncated row may land");
}
