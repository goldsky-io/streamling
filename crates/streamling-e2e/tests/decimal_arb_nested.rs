//! Adversarial e2e tests: COMPLEX types carrying decimal_arb (nested struct,
//! array-of-records) across boundaries that natively support nesting — JSON
//! (print) and Avro (Kafka sink). The goal is to KNOW and pin the behavior:
//! nested decimal_arb either round-trips or it doesn't, and the test records
//! which. Nested input is built directly as an avro datum (the harness's
//! flat producers can't express nested decimals).
//!
//! (Postgres writes nested columns as JSONB through the same JSON encoder; its
//! projection is covered by the connector's unit tests. ClickHouse stores
//! nested leaves in `Array` / `Tuple` columns; the tests at the bottom cover
//! it.)

use apache_avro::types::Value;
use apache_avro::Decimal;
use num_bigint::BigInt;
use std::str::FromStr;
use streamling_e2e::{init_tracing, PipelineOpts, TestContext, TestContextOptions};

fn base_opts() -> PipelineOpts {
    PipelineOpts::new()
        .timeout(std::time::Duration::from_secs(60))
        .env("STREAMLING__PLUGIN__PATH", "")
        .env("STREAMLING__PLUGIN__PREPROCESSOR_IDS", "")
        .env("STREAMLING__PLUGIN__SIDE_OUTPUT_IDS", "")
}

/// Pipeline YAML: kafka `topic` -> Print (JSON).
fn print_from(topic: &str) -> String {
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
    type: print
    from: src
"#
    )
}

/// Pipeline YAML: kafka(avro) `input` -> Kafka Avro sink on `output`.
fn avro_sink(input: &str, output: &str) -> String {
    format!(
        r#"
sources:
  src:
    type: kafka
    topic: {input}
    starting_offsets: earliest
    primary_key: id
transforms: {{}}
sinks:
  ksink:
    type: kafka
    from: src
    topic: {output}
    topic_partitions: 1
    data_format: avro
"#
    )
}

// record { id: long, inner: record { amt: decimal(100,0) } }
const NESTED_STRUCT_SCHEMA: &str = r#"{
    "type": "record", "name": "R",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "inner", "type": {"type": "record", "name": "Inner", "fields": [
            {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 100, "scale": 0}}
        ]}}
    ]
}"#;

// record { id: long, items: array<record { amt: decimal(100,0) }> }  (the "traces" shape)
const ARRAY_STRUCT_SCHEMA: &str = r#"{
    "type": "record", "name": "R",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "items", "type": {"type": "array", "items": {"type": "record", "name": "X", "fields": [
            {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 100, "scale": 0}}
        ]}}}
    ]
}"#;

const BIG: &str = "123456789012345678901234567890"; // 30-digit value, > 2^64

fn decimal_val(unscaled: &str) -> Value {
    Value::Decimal(Decimal::from(
        BigInt::from_str(unscaled).unwrap().to_signed_bytes_be(),
    ))
}

/// nested struct with a decimal_arb child -> Print (JSON). Documents whether the
/// JSON serializer renders the nested decimal as its value.
#[tokio::test]
async fn nested_struct_decimal_arb_to_print_json() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();

    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        (
            "inner".to_string(),
            Value::Record(vec![("amt".to_string(), decimal_val(BIG))]),
        ),
    ]);
    ctx.kafka
        .produce_avro_value(NESTED_STRUCT_SCHEMA, rec)
        .await
        .unwrap();

    let captured = ctx
        .run_pipeline_with_capture(&print_from(&ctx.kafka_topic), base_opts().record_limit(1))
        .await
        .unwrap();

    let blob = format!("{:?}", captured.column_values("inner"));
    // F6 FIXED: the JSON serializer now rewrites decimal_arb leaves recursively
    // (by field metadata), so a decimal_arb NESTED in a struct renders as its
    // decimal value, not the raw canonical bytes in hex.
    assert!(
        blob.contains(BIG),
        "nested decimal_arb must render its decimal value (F6 fixed); got: {blob}"
    );
    assert!(
        !blob.contains("00018ee90ff6c373e0ee4e3f0ad2"),
        "nested decimal_arb must NOT render as canonical-byte hex (F6 regressed); got: {blob}"
    );
}

/// array-of-records each with a decimal_arb -> Print (JSON). The blockchain
/// "transfers" shape. Documents the JSON serializer behavior for nested arrays.
#[tokio::test]
async fn array_of_decimal_arb_to_print_json() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();

    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        (
            "items".to_string(),
            Value::Array(vec![
                Value::Record(vec![("amt".to_string(), decimal_val(BIG))]),
                Value::Record(vec![("amt".to_string(), decimal_val("7"))]),
            ]),
        ),
    ]);
    ctx.kafka
        .produce_avro_value(ARRAY_STRUCT_SCHEMA, rec)
        .await
        .unwrap();

    let captured = ctx
        .run_pipeline_with_capture(&print_from(&ctx.kafka_topic), base_opts().record_limit(1))
        .await
        .unwrap();

    let blob = format!("{:?}", captured.column_values("items"));
    // F6 FIXED: array<record<decimal_arb>> now renders each element's decimal
    // value (recursive metadata-driven rewrite), not the canonical bytes as hex.
    assert!(
        blob.contains(BIG) && blob.contains('7'),
        "array<decimal_arb> must render element values (F6 fixed); got: {blob}"
    );
    assert!(
        !blob.contains("00018ee90ff6c373e0ee4e3f0ad2"),
        "array<decimal_arb> must NOT render as canonical-byte hex (F6 regressed); got: {blob}"
    );
}

/// nested struct with decimal_arb -> Kafka **Avro sink** -> re-read -> Print JSON.
/// F7 FIXED: the avro schema builder now emits nested decimal_arb with the
/// `decimal` logicalType (it no longer round-trips the struct schema through
/// canonical_form, which stripped logicalType), so the sink encodes the nested
/// value. The re-read + print also confirms the nested value survives end-to-end
/// (decode C1 + render F6).
#[tokio::test]
async fn nested_struct_decimal_arb_kafka_avro_sink_round_trip() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();

    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        (
            "inner".to_string(),
            Value::Record(vec![("amt".to_string(), decimal_val(BIG))]),
        ),
    ]);
    ctx.kafka
        .produce_avro_value(NESTED_STRUCT_SCHEMA, rec)
        .await
        .unwrap();

    let out_topic = ctx.create_kafka_topic("nestout").await.unwrap();

    // Pipeline 1: kafka(avro) source -> kafka(avro) sink. Must succeed now.
    let s1 = ctx
        .run_pipeline_with_opts(
            &avro_sink(&ctx.kafka_topic, &out_topic.topic),
            base_opts().record_limit(1),
        )
        .await
        .unwrap();
    assert!(
        s1.success(),
        "nested decimal_arb must encode to the Avro sink (F7 fixed)"
    );

    // Pipeline 2: read the avro-sink output back -> Print (JSON). The nested
    // decimal must render its value (decode C1 + JSON render F6), not hex.
    let captured = ctx
        .run_pipeline_with_capture(&print_from(&out_topic.topic), base_opts().record_limit(1))
        .await
        .unwrap();
    let blob = format!("{:?}", captured.column_values("inner"));
    assert!(
        blob.contains(BIG),
        "nested decimal_arb must survive the Avro sink round-trip with its value; got: {blob}"
    );
    assert!(
        !blob.contains("00018ee90ff6c373e0ee4e3f0ad2"),
        "round-tripped nested decimal_arb must not render as hex; got: {blob}"
    );
}

// record { id: long, traces: array<null | record { amt: decimal(78,0) }>,
//          transactions: array<null | record { amt: decimal(78,0) }> }
const TWO_ARRAYS_OF_RECORDS_SCHEMA: &str = r#"{
    "type": "record", "name": "R",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "traces", "type": {"type": "array", "items": ["null", {"type": "record", "name": "Trace", "fields": [
            {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}}
        ]}]}},
        {"name": "transactions", "type": {"type": "array", "items": ["null", {"type": "record", "name": "Tx", "fields": [
            {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}}
        ]}]}}
    ]
}"#;

const U256_MAX: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";
const I256_MIN: &str =
    "-57896044618658097711785492504343953926634992332820282019728792003956564819968";

/// Dotted SQL aliases create distinct Avro namespaces. A list item can keep
/// the same short record name in each namespace; treating the names as a
/// global collision changes a previously compatible registered schema.
#[tokio::test]
async fn namespaced_lists_keep_their_avro_record_names() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();
    ctx.kafka
        .produce_avro_value(
            ARRAY_STRUCT_SCHEMA,
            Value::Record(vec![
                ("id".into(), Value::Long(1)),
                (
                    "items".into(),
                    Value::Array(vec![Value::Record(vec![("amt".into(), decimal_val(BIG))])]),
                ),
            ]),
        )
        .await
        .unwrap();
    let output = ctx.create_kafka_topic("namespaces").await.unwrap();
    let pipeline = format!(
        r#"
sources:
  src:
    type: kafka
    topic: {input}
    starting_offsets: earliest
    primary_key: id
transforms:
  namespaced:
    type: sql
    sql: >-
      SELECT id, named_struct('l', items) AS "a.x",
      named_struct('l', items) AS "b.x" FROM src
    primary_key: id
sinks:
  out:
    type: kafka
    from: namespaced
    topic: {output}
    topic_partitions: 1
    data_format: avro
"#,
        input = ctx.kafka_topic,
        output = output.topic,
    );
    let run = ctx
        .run_pipeline_raw(&pipeline, base_opts().record_limit(1))
        .await
        .unwrap();
    assert!(
        run.status.success(),
        "namespaced records must encode: {}\n{}",
        run.stdout,
        run.stderr,
    );

    let registered: serde_json::Value = reqwest::get(format!(
        "{}/subjects/{}-value/versions/latest",
        ctx.config.schema_registry_url, output.topic,
    ))
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    // Parsed and re-serialized so registry formatting cannot matter (records
    // serialize their short name, namespace apart). Each list's item record
    // keeps its short `item_*` name in its column's namespace; were the
    // namespace lost, the two would collide and the writer rename one.
    let schema = apache_avro::Schema::parse_str(registered["schema"].as_str().unwrap()).unwrap();
    let schema = serde_json::to_string(&schema).unwrap();
    assert_eq!(
        schema.matches(r#""name":"item_"#).count(),
        2,
        "both list items keep their short record name: {schema}"
    );

    let captured = ctx
        .run_pipeline_with_capture(&print_from(&output.topic), base_opts().record_limit(1))
        .await
        .unwrap();
    for column in ["a__x", "b__x"] {
        let values = format!("{:?}", captured.column_values(column));
        assert!(
            values.contains(BIG),
            "decimal missing from {column}: {values}"
        );
    }
}

/// Two arrays of nullable records, each record holding a 256-bit decimal ->
/// Kafka **Avro sink** -> re-read -> Print JSON. The sink's schema used to name
/// every list-item record `item_item`, so a second list of records redefined
/// that name and no record could be encoded; each list now gets its own record
/// name, and every boundary value comes back exactly.
#[tokio::test]
async fn two_arrays_of_records_with_wide_decimals_kafka_avro_sink_round_trip() {
    init_tracing();
    let ctx = TestContext::new().await.unwrap();

    let item = |amt: &str| {
        Value::Union(
            1,
            Box::new(Value::Record(vec![("amt".to_string(), decimal_val(amt))])),
        )
    };
    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        (
            "traces".to_string(),
            Value::Array(vec![
                item("1"),
                Value::Union(0, Box::new(Value::Null)),
                item("1000000000000000000"),
            ]),
        ),
        (
            "transactions".to_string(),
            Value::Array(vec![item(U256_MAX), item(I256_MIN)]),
        ),
    ]);
    ctx.kafka
        .produce_avro_value(TWO_ARRAYS_OF_RECORDS_SCHEMA, rec)
        .await
        .unwrap();

    let out_topic = ctx.create_kafka_topic("twolists").await.unwrap();
    let s1 = ctx
        .run_pipeline_with_opts(
            &avro_sink(&ctx.kafka_topic, &out_topic.topic),
            base_opts().record_limit(1),
        )
        .await
        .unwrap();
    assert!(
        s1.success(),
        "two arrays of records must encode to the Avro sink"
    );

    let captured = ctx
        .run_pipeline_with_capture(&print_from(&out_topic.topic), base_opts().record_limit(1))
        .await
        .unwrap();
    assert_eq!(
        captured.column_values("traces"),
        [&serde_json::json!([{"amt": "1"}, null, {"amt": "1000000000000000000"}])]
    );
    assert_eq!(
        captured.column_values("transactions"),
        [&serde_json::json!([{"amt": U256_MAX}, {"amt": I256_MIN}])]
    );
}

// record { id: long, items: array<record { amt: decimal(100,18) }> }
const ARRAY_STRUCT_WIDE_FRACTION_SCHEMA: &str = r#"{
    "type": "record", "name": "R",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "items", "type": {"type": "array", "items": {"type": "record", "name": "X", "fields": [
            {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 100, "scale": 18}}
        ]}}}
    ]
}"#;

fn array_to_clickhouse_yaml(ctx: &TestContext, transforms: &str, from: &str) -> String {
    clickhouse_yaml(ctx, transforms, from, "nested_items")
}

fn clickhouse_yaml(ctx: &TestContext, transforms: &str, from: &str, table: &str) -> String {
    format!(
        r#"
sources:
  src:
    type: kafka
    topic: {input}
    starting_offsets: earliest
    primary_key: id
transforms: {transforms}
sinks:
  out:
    type: clickhouse
    from: {from}
    table: '{table}'
    primary_key: id
"#,
        input = ctx.kafka_topic,
    )
}

/// Coerced and native nested leaves round-trip through the real Arrow insert.
/// The native leaves cover UInt256 and Int256 boundaries and byte order.
#[tokio::test]
async fn array_of_wide_decimal_arb_to_clickhouse_with_coerce_to_string() {
    init_tracing();
    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .unwrap();

    let schema = r#"{
        "type": "record", "name": "R",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "items", "type": {"type": "array", "items": {"type": "record", "name": "X", "fields": [
                {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 100, "scale": 18}}
            ]}}},
            {"name": "unsigned_one", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}},
            {"name": "unsigned_max", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}},
            {"name": "signed_min", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}},
            {"name": "signed_max", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}}
        ]
    }"#;
    let i256_max = "57896044618658097711785492504343953926634992332820282019728792003956564819967";

    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        (
            "items".to_string(),
            Value::Array(vec![
                // 1.000000000000000001
                Value::Record(vec![(
                    "amt".to_string(),
                    decimal_val("1000000000000000001"),
                )]),
                // -123456789012345678901234567890.5
                Value::Record(vec![(
                    "amt".to_string(),
                    decimal_val("-123456789012345678901234567890500000000000000000"),
                )]),
            ]),
        ),
        ("unsigned_one".to_string(), decimal_val("1")),
        ("unsigned_max".to_string(), decimal_val(U256_MAX)),
        ("signed_min".to_string(), decimal_val(I256_MIN)),
        ("signed_max".to_string(), decimal_val(i256_max)),
    ]);
    ctx.kafka.produce_avro_value(schema, rec).await.unwrap();
    let transforms = r#"
  nested:
    type: sql
    primary_key: id
    sql: |
      SELECT id, items, make_array(named_struct(
        'unsigned_one', unsigned_one,
        'unsigned_max', unsigned_max,
        'signed_min', to_decimal_arb_from_string(decimal_arb_to_string(signed_min), 78, 0, 'i256'),
        'signed_max', to_decimal_arb_from_string(decimal_arb_to_string(signed_max), 78, 0, 'i256')
      )) AS native FROM src
"#;
    let yaml = array_to_clickhouse_yaml(&ctx, transforms, "nested");

    let output = ctx
        .run_pipeline_raw(
            &yaml,
            base_opts().record_limit(1).env(
                "STREAMLING__CLICKHOUSE_SINK__COLUMNS",
                r#"[{"name":"items","coerce_to":"string"}]"#,
            ),
        )
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "nested decimal_arb with coerce_to: string must load into ClickHouse.\nstdout:\n{}\nstderr:\n{}",
        output.stdout,
        output.stderr,
    );

    let clickhouse = ctx.clickhouse.as_ref().unwrap();
    let columns = clickhouse.get_column_types("nested_items").await.unwrap();
    let items = columns
        .iter()
        .find(|(name, _)| name == "items")
        .expect("items column");
    assert_eq!(items.1, "Array(Tuple(amt String))");
    let values: String = clickhouse
        .query_one("SELECT toString(arrayMap(t -> t.1, items)) FROM nested_items")
        .await
        .unwrap();
    assert_eq!(
        values,
        "['1.000000000000000001','-123456789012345678901234567890.500000000000000000']"
    );
    let native = columns
        .iter()
        .find(|(name, _)| name == "native")
        .expect("native column");
    assert_eq!(
        native.1,
        "Array(Tuple(unsigned_one Nullable(UInt256), unsigned_max Nullable(UInt256), signed_min Nullable(Int256), signed_max Nullable(Int256)))"
    );
    for (name, expected) in [
        ("unsigned_one", "1"),
        ("unsigned_max", U256_MAX),
        ("signed_min", I256_MIN),
        ("signed_max", i256_max),
    ] {
        let value: String = clickhouse
            .query_one(&format!(
                "SELECT toString(arrayMap(t -> tupleElement(t, '{name}'), native)) FROM nested_items"
            ))
            .await
            .unwrap();
        assert_eq!(value, format!("[{expected}]"), "{name}");
    }
}

/// A quoted table name reaches ClickHouse as SQL in both the INSERT and the
/// column listing the sink checks nested UInt256 / Int256 leaves against, so
/// a matching destination is written.
#[tokio::test]
async fn nested_native_int_into_a_quoted_table_name() {
    init_tracing();
    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .unwrap();
    let schema = r#"{
        "type": "record", "name": "R",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "unsigned_max", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}}
        ]
    }"#;
    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        ("unsigned_max".to_string(), decimal_val(U256_MAX)),
    ]);
    ctx.kafka.produce_avro_value(schema, rec).await.unwrap();
    let transforms = r#"
  nested:
    type: sql
    primary_key: id
    sql: SELECT id, make_array(named_struct('v', unsigned_max)) AS native FROM src
"#;
    let yaml = clickhouse_yaml(&ctx, transforms, "nested", "`trace-events`");

    let output = ctx
        .run_pipeline_raw(&yaml, base_opts().record_limit(1))
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "nested UInt256 into a quoted table name must load.\nstdout:\n{}\nstderr:\n{}",
        output.stdout,
        output.stderr,
    );
    let clickhouse = ctx.clickhouse.as_ref().unwrap();
    let value: String = clickhouse
        .query_one("SELECT toString(arrayMap(t -> t.1, native)) FROM `trace-events`")
        .await
        .unwrap();
    assert_eq!(value, format!("[{U256_MAX}]"));
}

/// The same shape without the directive: a 100-digit fractional leaf fits no
/// ClickHouse numeric type, so the pipeline is still rejected at config load,
/// with an error naming the nested leaf and the opt-in.
#[tokio::test]
async fn array_of_wide_decimal_arb_to_clickhouse_without_directive_is_rejected() {
    init_tracing();
    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .unwrap();
    // A record to read, so a regression that accepts the config finishes
    // fast and fails the assertion below instead of timing out.
    let rec = Value::Record(vec![
        ("id".to_string(), Value::Long(1)),
        (
            "items".to_string(),
            Value::Array(vec![Value::Record(vec![(
                "amt".to_string(),
                decimal_val("1"),
            )])]),
        ),
    ]);
    ctx.kafka
        .produce_avro_value(ARRAY_STRUCT_WIDE_FRACTION_SCHEMA, rec)
        .await
        .unwrap();

    let output = ctx
        .run_pipeline_raw(
            &array_to_clickhouse_yaml(&ctx, "{}", "src"),
            base_opts().record_limit(1),
        )
        .await
        .unwrap();
    assert!(!output.status.success(), "pipeline must be rejected");
    let combined = format!("{}\n{}", output.stdout, output.stderr);
    assert!(
        combined.contains("items.") && combined.contains(".amt"),
        "error names the nested leaf: {combined}"
    );
    assert!(
        combined.contains("coerce_to: string"),
        "error points at the opt-in: {combined}"
    );
}
