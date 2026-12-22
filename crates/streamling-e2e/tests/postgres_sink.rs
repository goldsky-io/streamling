//! PostgreSQL sink e2e tests.
//!
//! These tests verify that streamling can correctly read from Kafka and write to PostgreSQL.
//! Ported from crates/streamling/tests/pipeline_postgres_sink.rs

use serde::Serialize;
use std::collections::BTreeMap;
use std::time::Duration;
use streamling_e2e::{init_tracing, PipelineOpts, TestContext};

// ============================================================================
// Test Record Types
// ============================================================================

/// Basic test record structure
#[derive(Debug, Clone, Serialize)]
struct TestRecord {
    id: i64,
    value: String,
    timestamp: i64,
}

const TEST_SCHEMA: &str = r#"{
    "type": "record",
    "name": "TestRecord",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "value", "type": "string"},
        {"name": "timestamp", "type": "long"}
    ]
}"#;

/// JSONB test record with nested types
#[derive(Debug, Clone, Serialize)]
struct JsonbTestRecord {
    id: i64,
    metadata: Metadata,
    tags: Vec<String>,
    data: String,
}

#[derive(Debug, Clone, Serialize)]
struct Metadata {
    key: String,
    value: i32,
}

const JSONB_SCHEMA: &str = r#"{
    "type": "record",
    "name": "JsonbTestMessage",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "metadata", "type": {"type": "record", "name": "Metadata", "fields": [
            {"name": "key", "type": "string"},
            {"name": "value", "type": "int"}
        ]}},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "data", "type": "string"}
    ]
}"#;

/// Composite primary key test record
#[derive(Debug, Clone, Serialize)]
struct CompositePkRecord {
    id: i64,
    version: i64,
    value: String,
}

const COMPOSITE_PK_SCHEMA: &str = r#"{
    "type": "record",
    "name": "CompositePkTestMessage",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "version", "type": "long"},
        {"name": "value", "type": "string"}
    ]
}"#;

// ============================================================================
// Scenario 1: Basic Kafka to Postgres sink
// ============================================================================

/// Basic test: read records from Kafka and write to PostgreSQL
#[tokio::test]
async fn test_basic_postgres_sink() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let records: Vec<TestRecord> = (1..=10)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_basic
    schema: public
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 10)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_basic")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 10, "Should have 10 records in output table");

    let rows: Vec<(i64, String, i64)> = ctx
        .postgres
        .query("SELECT id, value, timestamp FROM public.test_basic WHERE id = 1")
        .await
        .expect("Failed to query record");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[0].1, "value_1");
    assert_eq!(rows[0].2, 1001);
}

// ============================================================================
// Scenario 2: Multiple Batches
// ============================================================================

/// Test multiple batch processing
#[tokio::test]
async fn test_multiple_batches() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Create 18 records to span multiple batches
    let records: Vec<TestRecord> = (1..=18)
        .map(|i| TestRecord {
            id: i,
            value: format!("batch_value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_batches
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 10
    batch_flush_interval: 1000ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 18)
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_batches")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 18, "Should have 18 records after multiple batches");
}

/// A batch with more than 65,535 values (rows x columns, or rows x key
/// columns for a DELETE) does not fit in one PostgreSQL statement, and a
/// composite-key DELETE of thousands of rows must not exceed the Postgres
/// stack depth limit.
#[tokio::test]
async fn test_large_batches_with_composite_key() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    let names: Vec<String> = (0..10).map(|i| format!("c{i}")).collect();
    let fields: Vec<String> = names
        .iter()
        .map(|name| format!(r#"{{"name": "{name}", "type": "long"}}"#))
        .collect();
    ctx.kafka
        .register_schema(&format!(
            r#"{{"type": "record", "name": "WideRecord", "fields": [{}]}}"#,
            fields.join(", ")
        ))
        .await
        .expect("Failed to register schema");

    let record = |row: i64| -> BTreeMap<String, i64> {
        names.iter().map(|name| (name.clone(), row)).collect()
    };
    let inserts: Vec<_> = (0..20_000).map(record).collect();
    let deletes: Vec<_> = (0..10_000).map(record).collect();
    ctx.kafka
        .produce_avro_records(&inserts)
        .await
        .expect("Failed to produce records");
    ctx.kafka
        .produce_avro_records_with_op(&deletes, "d")
        .await
        .expect("Failed to produce delete records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: c0,c1,c2,c3,c4,c5,c6

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_large_batches
    schema: public
    primary_key: c0,c1,c2,c3,c4,c5,c6
    on_conflict: update
    batch_size: 10000
    batch_flush_interval: 30s
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 30_000)
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_large_batches WHERE c0 >= 10000 AND c0 = c9")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 10_000);
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_large_batches")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 10_000);
}

/// Graph CDC keys each version by its `vid`, so the versions of one entity
/// can reach a batch in any order. The newer version must win.
#[tokio::test]
async fn test_conditional_upsert_column_keeps_the_highest_version_in_a_batch() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(
            r#"{"type": "record", "name": "Versioned", "fields": [
                {"name": "id", "type": "long"},
                {"name": "vid", "type": "long"},
                {"name": "value", "type": "long"}
            ]}"#,
        )
        .await
        .expect("Failed to register schema");

    let version = |id: i64, vid: i64| -> BTreeMap<String, i64> {
        BTreeMap::from([
            ("id".to_string(), id),
            ("vid".to_string(), vid),
            ("value".to_string(), vid),
        ])
    };
    let newer: Vec<_> = (0..100).map(|id| version(id, 2)).collect();
    let older: Vec<_> = (0..100).map(|id| version(id, 1)).collect();
    ctx.kafka
        .produce_avro_records(&newer)
        .await
        .expect("Failed to produce records");
    ctx.kafka
        .produce_avro_records_with_op(&older, "u")
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_conditional_upsert
    schema: public
    primary_key: id
    conditional_upsert_column: vid
    batch_size: 1000
    batch_flush_interval: 30s
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 100)
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_conditional_upsert WHERE vid = 2 AND value = 2")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 100);
}

/// A stored row is not replaced by an older version that arrives in a later flush.
#[tokio::test]
async fn test_conditional_upsert_column_keeps_a_newer_stored_row() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(
            r#"{"type": "record", "name": "Versioned", "fields": [
                {"name": "id", "type": "long"},
                {"name": "vid", "type": "long"},
                {"name": "value", "type": "long"}
            ]}"#,
        )
        .await
        .expect("Failed to register schema");

    for sql in [
        "CREATE TABLE public.test_conditional_upsert_stored (id BIGINT PRIMARY KEY, vid BIGINT, value BIGINT)",
        "INSERT INTO public.test_conditional_upsert_stored SELECT g, 2, 2 FROM generate_series(0, 99) g",
    ] {
        ctx.postgres
            .execute(sql)
            .await
            .expect("Failed to seed the table");
    }

    let older: Vec<_> = (0..100i64)
        .map(|id| {
            BTreeMap::from([
                ("id".to_string(), id),
                ("vid".to_string(), 1),
                ("value".to_string(), 1),
            ])
        })
        .collect();
    ctx.kafka
        .produce_avro_records_with_op(&older, "u")
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_conditional_upsert_stored
    schema: public
    primary_key: id
    conditional_upsert_column: vid
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 100)
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_conditional_upsert_stored WHERE vid = 2 AND value = 2")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 100);
}

/// A delete removes a stored row only when the row is not newer than the delete.
#[tokio::test]
async fn test_conditional_upsert_column_delete_keeps_a_newer_stored_row() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(
            r#"{"type": "record", "name": "Versioned", "fields": [
                {"name": "id", "type": "long"},
                {"name": "vid", "type": "long"},
                {"name": "value", "type": "long"}
            ]}"#,
        )
        .await
        .expect("Failed to register schema");

    for sql in [
        "CREATE TABLE public.test_conditional_upsert_delete (id BIGINT PRIMARY KEY, vid BIGINT, value BIGINT)",
        "INSERT INTO public.test_conditional_upsert_delete SELECT g, 2, 2 FROM generate_series(0, 99) g",
    ] {
        ctx.postgres
            .execute(sql)
            .await
            .expect("Failed to seed the table");
    }

    // Ids 0..50 get a delete of an older version, ids 50..100 of the stored one.
    let deletes: Vec<_> = (0..100i64)
        .map(|id| {
            let vid = if id < 50 { 1 } else { 2 };
            BTreeMap::from([
                ("id".to_string(), id),
                ("vid".to_string(), vid),
                ("value".to_string(), vid),
            ])
        })
        .collect();
    ctx.kafka
        .produce_avro_records_with_op(&deletes, "d")
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_conditional_upsert_delete
    schema: public
    primary_key: id
    conditional_upsert_column: vid
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 100)
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let count = ctx
        .postgres
        .count(
            "SELECT COUNT(*) FROM public.test_conditional_upsert_delete WHERE id < 50 AND vid = 2",
        )
        .await
        .expect("Failed to query count");
    assert_eq!(count, 50);
    let remaining = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_conditional_upsert_delete")
        .await
        .expect("Failed to query count");
    assert_eq!(remaining, 50);
}

/// A sink input without the column writes as if the option were not set.
#[tokio::test]
async fn test_conditional_upsert_column_absent_from_the_input_is_ignored() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    let records: Vec<TestRecord> = (0..10)
        .map(|id| TestRecord {
            id,
            value: format!("v{id}"),
            timestamp: id,
        })
        .collect();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_conditional_upsert_absent
    schema: public
    primary_key: id
    conditional_upsert_column: vid
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 10)
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_conditional_upsert_absent")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 10);
}

// ============================================================================
// Scenario 3: JSONB Types
// ============================================================================

/// Test nested struct and array types stored as JSONB
#[tokio::test]
async fn test_jsonb_types() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(JSONB_SCHEMA)
        .await
        .expect("Failed to register schema");

    let records: Vec<JsonbTestRecord> = (1..=10)
        .map(|i| JsonbTestRecord {
            id: i,
            metadata: Metadata {
                key: format!("key_{}", i - 1),
                value: ((i - 1) * 10) as i32,
            },
            tags: vec![format!("tag_{}", i - 1), format!("tag_{}", i + 99)],
            data: format!("data_{}", i - 1),
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_jsonb
    schema: public
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 10)
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_jsonb")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 10, "Should have 10 records");

    // Verify JSONB type for metadata column
    let jsonb_check: Vec<(String,)> = ctx
        .postgres
        .query("SELECT pg_typeof(metadata)::text FROM public.test_jsonb LIMIT 1")
        .await
        .expect("Failed to check type");
    assert!(
        jsonb_check[0].0.contains("jsonb"),
        "metadata should be JSONB type"
    );

    // Verify JSONB type for tags column
    let tags_check: Vec<(String,)> = ctx
        .postgres
        .query("SELECT pg_typeof(tags)::text FROM public.test_jsonb LIMIT 1")
        .await
        .expect("Failed to check type");
    assert!(
        tags_check[0].0.contains("jsonb"),
        "tags should be JSONB type"
    );
}

// ============================================================================
// Scenario 4: Deduplication (Upsert)
// ============================================================================

/// Test deduplication: records with same primary key should be deduplicated
#[tokio::test]
async fn test_deduplication() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Send 5 records with duplicate IDs:
    // id=1: "first" -> "third" -> "fifth" (3 records, keep latest)
    // id=2: "second" (1 record)
    // id=3: "fourth" (1 record)
    let records = vec![
        TestRecord {
            id: 1,
            value: "first".to_string(),
            timestamp: 100,
        },
        TestRecord {
            id: 2,
            value: "second".to_string(),
            timestamp: 200,
        },
        TestRecord {
            id: 1,
            value: "third".to_string(),
            timestamp: 300,
        },
        TestRecord {
            id: 3,
            value: "fourth".to_string(),
            timestamp: 400,
        },
        TestRecord {
            id: 1,
            value: "fifth".to_string(),
            timestamp: 500,
        },
    ];

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_dedup
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(5)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Should have 3 unique records after deduplication
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_dedup")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 3, "Should have 3 unique records after deduplication");

    // Verify id=1 has the latest value
    let rows: Vec<(i64, String, i64)> = ctx
        .postgres
        .query("SELECT id, value, timestamp FROM public.test_dedup WHERE id = 1")
        .await
        .expect("Failed to query record");
    assert_eq!(rows[0].1, "fifth", "id=1 should have latest value 'fifth'");
    assert_eq!(rows[0].2, 500, "id=1 should have latest timestamp 500");

    // Verify other records
    let id2: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_dedup WHERE id = 2")
        .await
        .expect("Failed to query");
    assert_eq!(id2[0].0, "second");

    let id3: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_dedup WHERE id = 3")
        .await
        .expect("Failed to query");
    assert_eq!(id3[0].0, "fourth");
}

// ============================================================================
// Scenario 5: Delete Operations
// ============================================================================

/// Test delete operations via Kafka delete headers (dbz.op='d')
///
/// This test produces all records upfront (inserts then deletes) and runs
/// a single pipeline to process them all. The final state should reflect
/// that id=1 and id=2 were deleted, leaving only id=3.
#[tokio::test]
async fn test_delete_operations() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce all records in order: 3 inserts, then 2 deletes
    // Final state should be: only id=3 remains
    let insert_records = vec![
        TestRecord {
            id: 1,
            value: "value_1".to_string(),
            timestamp: 100,
        },
        TestRecord {
            id: 2,
            value: "value_2".to_string(),
            timestamp: 200,
        },
        TestRecord {
            id: 3,
            value: "value_3".to_string(),
            timestamp: 300,
        },
    ];

    ctx.kafka
        .produce_avro_records(&insert_records)
        .await
        .expect("Failed to produce insert records");

    // Delete id=1 and id=2
    ctx.kafka
        .produce_avro_records_with_op(
            &[
                TestRecord {
                    id: 1,
                    value: "".to_string(),
                    timestamp: 0,
                },
                TestRecord {
                    id: 2,
                    value: "".to_string(),
                    timestamp: 0,
                },
            ],
            "d",
        )
        .await
        .expect("Failed to produce delete records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_delete
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    // Process all 5 records: 3 inserts + 2 deletes
    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(5)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Verify only id=3 remains (id=1 and id=2 were deleted)
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_delete")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 1, "Should have 1 record after delete operations");

    let remaining: Vec<(i64,)> = ctx
        .postgres
        .query("SELECT id FROM public.test_delete")
        .await
        .expect("Failed to query");
    assert_eq!(remaining[0].0, 3, "Only id=3 should remain");
}

// ============================================================================
// Scenario 6: Composite Primary Key
// ============================================================================

/// Test composite (multi-column) primary key
#[tokio::test]
async fn test_composite_primary_key() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(COMPOSITE_PK_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Records with composite PK (id, version):
    // (1,1) "initial_v1" -> (1,1) "updated_v1" (duplicate, should update)
    // (1,2) "value_v2"
    // (2,1) "value_v1"
    // (2,2) "value_v2"
    let records = vec![
        CompositePkRecord {
            id: 1,
            version: 1,
            value: "initial_v1".to_string(),
        },
        CompositePkRecord {
            id: 1,
            version: 2,
            value: "value_v2".to_string(),
        },
        CompositePkRecord {
            id: 2,
            version: 1,
            value: "value_v1".to_string(),
        },
        CompositePkRecord {
            id: 2,
            version: 2,
            value: "value_v2".to_string(),
        },
        CompositePkRecord {
            id: 1,
            version: 1,
            value: "updated_v1".to_string(),
        }, // duplicate
    ];

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_composite_pk
    schema: public
    primary_key: id,version
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(5)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Should have 4 unique (id,version) combinations
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_composite_pk")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 4, "Should have 4 unique records");

    // Verify (1,1) has updated value
    let row_1_1: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_composite_pk WHERE id = 1 AND version = 1")
        .await
        .expect("Failed to query");
    assert_eq!(
        row_1_1[0].0, "updated_v1",
        "(1,1) should have updated value"
    );

    // Verify other combinations exist
    let row_1_2: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_composite_pk WHERE id = 1 AND version = 2")
        .await
        .expect("Failed to query");
    assert_eq!(row_1_2[0].0, "value_v2");

    let row_2_1: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_composite_pk WHERE id = 2 AND version = 1")
        .await
        .expect("Failed to query");
    assert_eq!(row_2_1[0].0, "value_v1");

    let row_2_2: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_composite_pk WHERE id = 2 AND version = 2")
        .await
        .expect("Failed to query");
    assert_eq!(row_2_2[0].0, "value_v2");
}

// ============================================================================
// Scenario 7: On Conflict Behavior
// ============================================================================

/// Test on_conflict='nothing' behavior (skip duplicates)
#[tokio::test]
async fn test_on_conflict_nothing() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Insert initial record
    let initial = vec![TestRecord {
        id: 1,
        value: "original".to_string(),
        timestamp: 100,
    }];

    ctx.kafka
        .produce_avro_records(&initial)
        .await
        .expect("Failed to produce records");

    // First pipeline with on_conflict='update' to insert
    let pipeline_update = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_on_conflict
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline_update,
            PipelineOpts::new()
                .record_limit(1)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    // Verify initial insert
    let rows: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_on_conflict WHERE id = 1")
        .await
        .expect("Failed to query");
    assert_eq!(rows[0].0, "original");

    // Produce a conflicting record
    let conflict = vec![TestRecord {
        id: 1,
        value: "should_not_update".to_string(),
        timestamp: 200,
    }];

    ctx.kafka
        .produce_avro_records(&conflict)
        .await
        .expect("Failed to produce records");

    // Run with on_conflict='nothing' - should NOT update
    let pipeline_nothing = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_on_conflict
    schema: public
    primary_key: id
    on_conflict: nothing
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline_nothing,
            PipelineOpts::new()
                .record_limit(1)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    // Value should still be 'original' (not updated)
    let rows: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_on_conflict WHERE id = 1")
        .await
        .expect("Failed to query");
    assert_eq!(
        rows[0].0, "original",
        "Value should remain 'original' with on_conflict='nothing'"
    );
}

// ============================================================================
// Scenario 8: Conditional Update (update_where)
// ============================================================================

/// Test update_where to only update rows when the incoming timestamp is
/// strictly greater than the existing one. This exercises the WHERE clause on
/// ON CONFLICT DO UPDATE SET.
///
/// Steps:
///  1. Insert 3 rows via a normal `on_conflict: update` pipeline.
///  2. Produce 3 updates: id=1 newer ts (should update), id=2 older ts
///     (should NOT update), id=3 equal ts (should NOT update).
///  3. Run a second pipeline with `update_where` and verify.
#[tokio::test]
async fn test_update_where() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // -- Phase 1: seed initial rows --
    let initial_records = vec![
        TestRecord {
            id: 1,
            value: "original_1".to_string(),
            timestamp: 100,
        },
        TestRecord {
            id: 2,
            value: "original_2".to_string(),
            timestamp: 200,
        },
        TestRecord {
            id: 3,
            value: "original_3".to_string(),
            timestamp: 300,
        },
    ];

    ctx.kafka
        .produce_avro_records(&initial_records)
        .await
        .expect("Failed to produce initial records");

    let pipeline_seed = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_cond_update
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline_seed,
            PipelineOpts::new()
                .record_limit(3)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Seed pipeline should succeed");

    // Verify seed data
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_cond_update")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 3, "Should have 3 seeded rows");

    // -- Phase 2: produce updates with varied timestamps --
    let update_records = vec![
        TestRecord {
            id: 1,
            value: "updated_1".to_string(),
            timestamp: 999, // newer than 100 → should update
        },
        TestRecord {
            id: 2,
            value: "should_not_update".to_string(),
            timestamp: 50, // older than 200 → should NOT update
        },
        TestRecord {
            id: 3,
            value: "should_not_update_either".to_string(),
            timestamp: 300, // equal to 300 → should NOT update (strict >)
        },
    ];

    ctx.kafka
        .produce_avro_records(&update_records)
        .await
        .expect("Failed to produce update records");

    let pipeline_conditional = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_cond_update
    schema: public
    primary_key: id
    on_conflict: update
    update_where:
      timestamp: '>'
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    // record_limit(6): re-reads all 6 records from earliest (3 originals + 3 updates).
    // The originals hit ON CONFLICT WHERE with equal timestamps so are no-ops.
    let status = ctx
        .run_pipeline_with_opts(
            &pipeline_conditional,
            PipelineOpts::new()
                .record_limit(6)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(
        status.success(),
        "Conditional update pipeline should succeed"
    );

    // -- Phase 3: verify results --
    // id=1: was ts=100, got ts=999 → should be updated
    let row1: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT value, timestamp FROM public.test_cond_update WHERE id = 1")
        .await
        .expect("Failed to query id=1");
    assert_eq!(
        row1[0].0, "updated_1",
        "id=1 should be updated (newer timestamp)"
    );
    assert_eq!(row1[0].1, 999);

    // id=2: was ts=200, got ts=50 → should NOT be updated
    let row2: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT value, timestamp FROM public.test_cond_update WHERE id = 2")
        .await
        .expect("Failed to query id=2");
    assert_eq!(
        row2[0].0, "original_2",
        "id=2 should NOT be updated (older timestamp)"
    );
    assert_eq!(row2[0].1, 200);

    // id=3: was ts=300, got ts=300 → should NOT be updated (strict >)
    let row3: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT value, timestamp FROM public.test_cond_update WHERE id = 3")
        .await
        .expect("Failed to query id=3");
    assert_eq!(
        row3[0].0, "original_3",
        "id=3 should NOT be updated (equal timestamp, strict >)"
    );
    assert_eq!(row3[0].1, 300);

    // Still 3 rows total (no new rows inserted)
    let final_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_cond_update")
        .await
        .expect("Failed to query final count");
    assert_eq!(final_count, 3, "Should still have exactly 3 rows");
}

// ============================================================================
// Scenario 9: Parallel Postgres Sink (basic)
// ============================================================================

/// Test that parallelism > 1 correctly inserts all records.
/// Uses parallelism: 4 with enough records to span multiple parallel slices.
#[tokio::test]
async fn test_parallel_postgres_sink() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let records: Vec<TestRecord> = (1..=100)
        .map(|i| TestRecord {
            id: i,
            value: format!("parallel_value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_parallel
    schema: public
    primary_key: id
    on_conflict: update
    parallelism: 4
    batch_size: 25
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 100)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_parallel")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 100, "Should have all 100 records");

    // Spot-check a few records for correctness
    let rows: Vec<(i64, String, i64)> = ctx
        .postgres
        .query("SELECT id, value, timestamp FROM public.test_parallel WHERE id = 50")
        .await
        .expect("Failed to query record");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 50);
    assert_eq!(rows[0].1, "parallel_value_50");
    assert_eq!(rows[0].2, 1050);
}

// ============================================================================
// Scenario 10: Parallel Postgres Sink with Deduplication
// ============================================================================

/// Test that parallelism works correctly with deduplication.
/// Duplicate primary keys should be deduplicated before parallel inserts,
/// preventing conflicts.
#[tokio::test]
async fn test_parallel_postgres_sink_deduplication() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Create records with duplicates: id 1-5 each appear twice
    let mut records = Vec::new();
    for i in 1..=5 {
        records.push(TestRecord {
            id: i,
            value: format!("original_{}", i),
            timestamp: 1000 + i,
        });
    }
    for i in 1..=5 {
        records.push(TestRecord {
            id: i,
            value: format!("updated_{}", i),
            timestamp: 2000 + i,
        });
    }

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_parallel_dedup
    schema: public
    primary_key: id
    on_conflict: update
    parallelism: 3
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    // `batch_size: 1` (was 5) so no two rows share a batch. `parallelism` now
    // hash-partitions on the primary key, which puts both copies of an id on one
    // write stream — with a larger batch they would land in the same batch and be
    // collapsed by in-batch dedup, so fewer than 10 rows would ever be written and
    // the record limit would be unreachable.
    //
    // One row per batch also makes this a sharper test of the exchange: with no
    // in-batch dedup to mask it, a key whose two rows reached different streams
    // would race and could leave `original_i` as the final value.
    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(10)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Should have 5 unique records
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_parallel_dedup")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 5, "Should have 5 unique records after deduplication");

    // Verify records have the latest values
    let rows: Vec<(i64, String, i64)> = ctx
        .postgres
        .query("SELECT id, value, timestamp FROM public.test_parallel_dedup ORDER BY id")
        .await
        .expect("Failed to query records");
    assert_eq!(rows.len(), 5);
    for (idx, row) in rows.iter().enumerate() {
        let expected_id = (idx + 1) as i64;
        assert_eq!(row.0, expected_id);
        assert_eq!(row.1, format!("updated_{}", expected_id));
        assert_eq!(row.2, 2000 + expected_id);
    }
}

// ============================================================================
// Scenario 11: Parallel Postgres Sink with Deletes
// ============================================================================

/// Test that parallelism works correctly with delete operations.
#[tokio::test]
async fn test_parallel_postgres_sink_deletes() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Insert 10 records
    let insert_records: Vec<TestRecord> = (1..=10)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&insert_records)
        .await
        .expect("Failed to produce insert records");

    // Delete odd-numbered records (1, 3, 5, 7, 9)
    let delete_records: Vec<TestRecord> = (1..=10)
        .step_by(2)
        .map(|i| TestRecord {
            id: i,
            value: String::new(),
            timestamp: 0,
        })
        .collect();

    ctx.kafka
        .produce_avro_records_with_op(&delete_records, "d")
        .await
        .expect("Failed to produce delete records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_parallel_delete
    schema: public
    primary_key: id
    on_conflict: update
    parallelism: 3
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    // `batch_size: 1` (was 5) so an id's insert and its delete never share a
    // batch: `parallelism` hash-partitions on the primary key, so both land on
    // one write stream and in-batch dedup would collapse them, making the record
    // limit below unreachable. Keeping them as separate writes also means the
    // delete has to actually follow the insert on that stream — which is the
    // ordering guarantee the exchange exists to provide.
    // 10 inserts + 5 deletes = 15 total records
    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(15)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Should have 5 even-numbered records remaining
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_parallel_delete")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 5, "Should have 5 records after deleting odds");

    let remaining: Vec<(i64,)> = ctx
        .postgres
        .query("SELECT id FROM public.test_parallel_delete ORDER BY id")
        .await
        .expect("Failed to query");
    let ids: Vec<i64> = remaining.iter().map(|r| r.0).collect();
    assert_eq!(ids, vec![2, 4, 6, 8, 10], "Only even IDs should remain");
}

// ============================================================================
// Scenario 12: Generic batch accumulation on sink (batch_size / batch_flush_interval)
// ============================================================================

/// Test that the generic batch_size / batch_flush_interval config on a sink
/// correctly accumulates many small input batches and writes all records.
///
/// Forces the Kafka source to emit one-row batches (RECORD_BATCH_SIZE=1),
/// then configures the sink with batch_size=25 so the wrapping layer merges
/// them before writing to Postgres.
#[tokio::test]
async fn test_generic_batch_accumulation_on_sink() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let records: Vec<TestRecord> = (1..=50)
        .map(|i| TestRecord {
            id: i,
            value: format!("batch_value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id
    batch_size: 1

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_batch_accumulation
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 25
    batch_flush_interval: 500ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(&pipeline, PipelineOpts::new().record_limit(50))
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_batch_accumulation")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 50, "All 50 records should be written");
}

// ============================================================================
// Scenario 13: Read-only failover recovery (SQLSTATE 25006)
// ============================================================================

/// Simulate a primary→replica failover by flipping the test database to
/// `default_transaction_read_only = on` while the sink is mid-flight, then
/// flipping it back. The sink's existing connections are terminated each time
/// so their next reconnect inherits the new GUC. Verifies that
///   1) writes are provably blocked during the read-only window (the pool's
///      `before_acquire` gate evicts read-only connections instead of reusing
///      them forever),
///   2) the retry loop survives the window without exiting, and
///   3) all records land once writes are accepted again — without a restart.
///
/// Records are produced in two waves: wave 2 arrives only after the database
/// is read-only, so the pipeline cannot finish before the failover is
/// exercised — the test cannot pass vacuously.
///
/// Scope is per-database via `ALTER DATABASE "<test_db>" SET ...`, so parallel
/// tests against other isolated databases are unaffected.
#[tokio::test]
async fn test_postgres_sink_read_only_failover() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let make_records = |range: std::ops::RangeInclusive<i64>| -> Vec<TestRecord> {
        range
            .map(|i| TestRecord {
                id: i,
                value: format!("ro_value_{}", i),
                timestamp: 1000 + i,
            })
            .collect()
    };

    // Wave 1: enough records to get the sink writing, but not enough to let
    // the pipeline (record_limit = 50) finish before the failover is injected.
    ctx.kafka
        .produce_avro_records(&make_records(1..=25))
        .await
        .expect("Failed to produce wave 1");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_read_only_failover
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 5
    batch_flush_interval: 200ms
"#,
        topic = ctx.kafka_topic,
    );

    // Run the pipeline in the background so the test can flip the read-only
    // GUC while the sink is mid-flight.
    let pipeline_path = ctx.temp_dir.path().join("pipeline.yaml");
    std::fs::write(&pipeline_path, &pipeline).expect("Failed to write pipeline file");
    let mut env_vars = ctx.build_env_vars();
    env_vars.push((
        "STREAMLING__NUM_RECORDS_BEFORE_STOP".to_string(),
        "50".to_string(),
    ));
    let binary_path = ctx.config.streamling_bin.clone();

    let pipeline_task = tokio::spawn(async move {
        streamling_e2e::streamling::run_streamling(
            &pipeline_path,
            binary_path.as_deref(),
            &env_vars,
        )
        .await
    });

    // Wait until the sink has written at least one row, confirming the happy
    // path is live before we break it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let n = ctx
            .postgres
            .count("SELECT COUNT(*) FROM public.test_read_only_failover")
            .await
            .unwrap_or(0);
        if n > 0 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("sink did not write any rows within 30s");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let db = ctx.pg_database.clone();
    let quoted_db = db.replace('"', "\"\"");
    let escaped_db = db.replace('\'', "''");

    // Flip read-only on and force existing sink sessions to reconnect into the
    // new default, so the next INSERT raises SQLSTATE 25006.
    ctx.postgres
        .admin_execute(&format!(
            "ALTER DATABASE \"{}\" SET default_transaction_read_only = on",
            quoted_db
        ))
        .await
        .expect("ALTER DATABASE on failed");
    ctx.postgres
        .admin_execute(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = '{}' AND pid <> pg_backend_pid()",
            escaped_db
        ))
        .await
        .expect("pg_terminate_backend (on) failed");

    // Wave 2: produced only after the database is read-only, so these rows
    // cannot land until the failover resolves.
    ctx.kafka
        .produce_avro_records(&make_records(26..=50))
        .await
        .expect("Failed to produce wave 2");

    // Hold the read-only window long enough for the sink to hit 25006 and
    // exercise the connection-eviction path.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Writes must be blocked while the database is read-only; if all 50 rows
    // are present the failover was never actually exercised.
    let mid_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_read_only_failover")
        .await
        .expect("Failed to query count during read-only window");
    assert!(
        mid_count < 50,
        "read-only window did not block writes (count = {})",
        mid_count
    );

    // Resolve the failover. Deliberately do NOT terminate backends here: the
    // sink's pooled sessions still carry `default_transaction_read_only = on`
    // from when they connected, so recovery depends entirely on the pool's
    // `before_acquire` gate evicting them — exactly what this test defends.
    ctx.postgres
        .admin_execute(&format!(
            "ALTER DATABASE \"{}\" SET default_transaction_read_only = off",
            quoted_db
        ))
        .await
        .expect("ALTER DATABASE off failed");

    let status = tokio::time::timeout(Duration::from_secs(90), pipeline_task)
        .await
        .expect("pipeline did not finish within 90s after recovery")
        .expect("pipeline task panicked")
        .expect("pipeline returned error");
    assert!(
        status.success(),
        "Streamling should exit successfully after recovery"
    );

    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM public.test_read_only_failover")
        .await
        .expect("Failed to query count after recovery");
    assert_eq!(count, 50, "All 50 records should be written after recovery");
}

// ============================================================================
// Scenario 11: Narrowing a parallel source at a keyed sink
// ============================================================================

/// A sink narrower than its source: the exchange re-places rows from 4 streams
/// onto 2, keyed on the primary key.
///
/// Row-count completeness is covered by the `parallelism` suite; what this pins
/// is *ordering* through a narrowing exchange. Every id is produced twice, and
/// the second version may only win if both copies landed on the same write
/// stream in order — if a key's two rows reached different streams they would
/// race, and `original_i` could survive as the final value.
#[cfg(unix)]
#[tokio::test]
async fn test_keyed_sink_narrows_a_parallel_source() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    // More topic partitions than consumer instances, so the 4 instances really
    // do read disjoint slices and the sink genuinely narrows 4 -> 2.
    let topic = ctx
        .create_kafka_topic_with_partitions("narrowing", 8)
        .await
        .expect("Failed to create multi-partition topic");
    topic
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    const KEYS: i64 = 20;
    let mut records: Vec<TestRecord> = (1..=KEYS)
        .map(|i| TestRecord {
            id: i,
            value: format!("original_{i}"),
            timestamp: 1000 + i,
        })
        .collect();
    records.extend((1..=KEYS).map(|i| TestRecord {
        id: i,
        value: format!("updated_{i}"),
        timestamp: 2000 + i,
    }));
    // Keyed by `id`, so both copies of a key share a Kafka partition and reach
    // one consumer instance in order. Streamling preserves per-key ordering from
    // the source onward but cannot restore an order the source never had: with
    // the default empty key, librdkafka partitions randomly and a key's two rows
    // can arrive on unrelated streams with no defined relative order.
    topic
        .produce_avro_records_keyed(&records, |r| r.id.to_string())
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    parallelism: 4
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_narrowing_sink
    schema: public
    primary_key: id
    on_conflict: update
    parallelism: 2
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = topic.topic,
    );

    // Stop on the final state, not a record limit: a source consumer joining
    // late re-reads its new partitions before the first offset commit, and those
    // repeats can use up a limit before every key is read. A key stuck on its
    // first version runs out the wait and fails the assertions below.
    //
    // `batch_size: 1` so both copies of an id are written rather than collapsed
    // by in-batch dedup, which would hide the ordering property.
    let every_key_updated = async {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        while std::time::Instant::now() < deadline {
            let updated = ctx
                .postgres
                .count(
                    "SELECT COUNT(*) FROM public.test_narrowing_sink \
                     WHERE value = 'updated_' || id",
                )
                .await
                .unwrap_or(0);
            if updated == KEYS {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let (status, _) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            PipelineOpts::new().env("STREAMLING__RECORD_BATCH_SIZE", "1"),
            every_key_updated,
            Duration::from_secs(30),
        )
        .await
        .expect("Streamling must exit within 30s of SIGTERM");
    assert!(status.success(), "Streamling should exit successfully");

    let rows: Vec<(i64, String)> = ctx
        .postgres
        .query("SELECT id, value FROM public.test_narrowing_sink ORDER BY id")
        .await
        .expect("Failed to query rows");

    assert_eq!(rows.len(), KEYS as usize, "one row per key");
    for (id, value) in &rows {
        assert_eq!(
            value,
            &format!("updated_{id}"),
            "id={id} kept the wrong version, so its two rows did not share a write stream"
        );
    }
}

// ============================================================================
// Scenario 12: A destination table the sink did not create
// ============================================================================

/// A record whose every field is text, as a transform that casts to text emits.
#[derive(Debug, Clone, Serialize)]
struct TextRecord {
    id: String,
    amount: String,
    seen_at: String,
    flag: String,
    raw: String,
    tags: String,
    doc: String,
    code: String,
    mood: String,
}

const TEXT_SCHEMA: &str = r#"{
    "type": "record",
    "name": "TextRecord",
    "fields": [
        {"name": "id", "type": "string"},
        {"name": "amount", "type": "string"},
        {"name": "seen_at", "type": "string"},
        {"name": "flag", "type": "string"},
        {"name": "raw", "type": "string"},
        {"name": "tags", "type": "string"},
        {"name": "doc", "type": "string"},
        {"name": "code", "type": "string"},
        {"name": "mood", "type": "string"}
    ]
}"#;

fn text_record(id: &str) -> TextRecord {
    TextRecord {
        id: id.to_string(),
        amount: "123.4500".to_string(),
        seen_at: "2024-01-02 03:04:05".to_string(),
        flag: "true".to_string(),
        raw: "\\x0102ff".to_string(),
        tags: "{a,b}".to_string(),
        doc: r#"{"k": [1, 2]}"#.to_string(),
        code: "abcd".to_string(),
        mood: "ok".to_string(),
    }
}

/// NUL characters in a text value and in a text key do not stop the sink:
/// Postgres text cannot hold them, so the sink writes the value without them.
#[tokio::test]
async fn test_text_with_nul_characters_is_written_without_them() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEXT_SCHEMA)
        .await
        .expect("Failed to register schema");

    let mut with_nul = text_record("key\0_1");
    with_nul.code = "ab\0cd\0".to_string();
    ctx.kafka
        .produce_avro_records(&[with_nul, text_record("key_2")])
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_nul
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(2)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let rows: Vec<(String, String)> = ctx
        .postgres
        .query("SELECT id, code FROM public.test_nul ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(
        rows,
        vec![
            ("key_1".to_string(), "abcd".to_string()),
            ("key_2".to_string(), "abcd".to_string()),
        ]
    );
}

/// Text values reach the columns of a table created by hand with other types
/// (a nested domain, an enum, and a `timestamptz`, read as UTC whatever the
/// time zone of the database: the sink's sessions are UTC), and a delete
/// finds its row by a key of another type. The table keeps its types.
#[tokio::test]
async fn test_existing_table_keeps_its_column_types() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEXT_SCHEMA)
        .await
        .expect("Failed to register schema");

    let time_zone = format!(
        r#"ALTER DATABASE "{}" SET timezone = 'Asia/Tokyo'"#,
        ctx.pg_database
    );
    for sql in [
        time_zone.as_str(),
        "CREATE DOMAIN public.code4 AS character(4)",
        "CREATE DOMAIN public.amount_base AS numeric(20,4)",
        "CREATE DOMAIN public.amount AS public.amount_base",
        "CREATE TYPE public.mood AS ENUM ('ok', 'bad')",
        "CREATE TABLE public.test_table_types (id bigint PRIMARY KEY, amount public.amount, \
         seen_at timestamptz, flag boolean, raw text, tags text[], doc jsonb, code public.code4, \
         mood public.mood)",
    ] {
        ctx.postgres.execute(sql).await.expect(sql);
    }
    let column_types =
        "SELECT string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod), \
                        ', ' ORDER BY a.attnum) FROM pg_attribute a \
                        WHERE a.attrelid = 'public.test_table_types'::regclass AND a.attnum > 0";
    let types_before = ctx.postgres.query_rows_as_text(column_types).await.unwrap();

    ctx.kafka
        .produce_avro_records(&[text_record("1"), text_record("2")])
        .await
        .expect("Failed to produce records");
    ctx.kafka
        .produce_avro_records_with_op(&[text_record("2")], "d")
        .await
        .expect("Failed to produce delete record");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_table_types
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(3)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    assert_eq!(
        ctx.postgres.query_rows_as_text(column_types).await.unwrap(),
        types_before
    );
    let rows = ctx
        .postgres
        .query_rows_as_text(
            "SELECT id::text, (amount = 123.45)::text, \
             (seen_at = timestamptz '2024-01-02 03:04:05+00')::text, flag::text, raw, \
             array_to_string(tags, '|'), doc -> 'k' ->> 1, code::text, mood::text \
             FROM public.test_table_types",
        )
        .await
        .expect("Failed to query");
    assert_eq!(
        rows,
        vec![vec![
            "1",
            "true",
            "true",
            "true",
            "\\x0102ff",
            "a|b",
            "2",
            "abcd",
            "ok"
        ]]
    );
}

/// A table that lacks an output column gets no row and an error that names
/// the column; the sink writes, with no restart, once the column is added.
#[tokio::test]
async fn test_existing_table_without_an_output_column_waits_for_it() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    ctx.postgres
        .execute("CREATE TABLE public.test_missing_column (id bigint PRIMARY KEY, value text)")
        .await
        .expect("Failed to create table");

    ctx.kafka
        .produce_avro_records(&[TestRecord {
            id: 1,
            value: "value_1".to_string(),
            timestamp: 1001,
        }])
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_missing_column
    schema: public
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    let count = || async {
        ctx.postgres
            .count("SELECT COUNT(*) FROM public.test_missing_column")
            .await
            .expect("Failed to query count")
    };
    let add_the_column = async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(count().await, 0);
        ctx.postgres
            .execute(r#"ALTER TABLE public.test_missing_column ADD COLUMN "timestamp" bigint"#)
            .await
            .expect("Failed to add the column");
    };
    let (output, ()) = tokio::join!(
        ctx.run_pipeline_raw(
            &pipeline,
            PipelineOpts::new()
                .record_limit(1)
                .timeout(Duration::from_secs(90)),
        ),
        add_the_column
    );
    let output = output.expect("the pipeline should write the row and stop");
    assert!(output.status.success(), "stderr: {}", output.stderr);
    assert!(
        output
            .stderr
            .contains(r#"table "public"."test_missing_column" has no column ["timestamp"]"#),
        "stderr: {}",
        output.stderr
    );
    assert_eq!(count().await, 1);
}

/// A statement that fails on a column's type is retried with the casts of the
/// table as it is then: the sink writes, with no restart, once the type of the
/// column is changed.
#[tokio::test]
async fn test_changed_column_type_is_read_before_the_retry() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    ctx.postgres
        .execute(
            r#"CREATE TABLE public.test_retyped (id bigint PRIMARY KEY, value numeric, "timestamp" bigint)"#,
        )
        .await
        .expect("Failed to create table");

    ctx.kafka
        .produce_avro_records(&[TestRecord {
            id: 1,
            value: "value_1".to_string(),
            timestamp: 1001,
        }])
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_retyped
    schema: public
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    let count = || async {
        ctx.postgres
            .count("SELECT COUNT(*) FROM public.test_retyped")
            .await
            .expect("Failed to query count")
    };
    let retype_the_column = async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(count().await, 0);
        ctx.postgres
            .execute("ALTER TABLE public.test_retyped ALTER COLUMN value TYPE text")
            .await
            .expect("Failed to change the column type");
    };
    let (status, ()) = tokio::join!(
        ctx.run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(1)
                .timeout(Duration::from_secs(90)),
        ),
        retype_the_column
    );
    assert!(status.expect("Streamling execution failed").success());
    let rows: Vec<(String,)> = ctx
        .postgres
        .query("SELECT value FROM public.test_retyped")
        .await
        .expect("Failed to query");
    assert_eq!(rows, vec![("value_1".to_string(),)]);
}

/// A value the assignment to the column rejects stays an error: one longer
/// than a `character varying(n)` column or than a domain over one is not
/// truncated, and text is not stored as the bytes of a `bytea` column.
#[tokio::test]
async fn test_value_the_column_rejects_is_not_written() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    for sql in [
        "CREATE DOMAIN public.short3 AS character varying(3)",
        r#"CREATE TABLE public.test_varchar (id bigint PRIMARY KEY, value character varying(3), "timestamp" bigint)"#,
        r#"CREATE TABLE public.test_domain (id bigint PRIMARY KEY, value public.short3, "timestamp" bigint)"#,
        r#"CREATE TABLE public.test_bytea (id bigint PRIMARY KEY, value bytea, "timestamp" bigint)"#,
    ] {
        ctx.postgres.execute(sql).await.expect(sql);
    }

    ctx.kafka
        .produce_avro_records(&[TestRecord {
            id: 1,
            value: "value_1".to_string(),
            timestamp: 1001,
        }])
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  varchar_sink:
    type: postgres
    from: kafka_source
    table: test_varchar
    schema: public
    primary_key: id
    on_conflict: update
  domain_sink:
    type: postgres
    from: kafka_source
    table: test_domain
    schema: public
    primary_key: id
    on_conflict: update
  bytea_sink:
    type: postgres
    from: kafka_source
    table: test_bytea
    schema: public
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    // The sink retries the rejected statement until the test stops it.
    let result = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(1)
                .timeout(Duration::from_secs(15)),
        )
        .await;
    assert!(result.is_err(), "the pipeline wrote a rejected value");

    for table in ["test_varchar", "test_domain", "test_bytea"] {
        let count = ctx
            .postgres
            .count(&format!("SELECT COUNT(*) FROM public.{table}"))
            .await
            .expect("Failed to query count");
        assert_eq!(count, 0, "{table}");
    }
}

/// A table the sink creates, written through the casts to its column types:
/// names longer than the 63 bytes Postgres keeps, a mixed-case column, a
/// composite key, NULL in each column, and text-bound numbers, timestamps and
/// JSON.
#[tokio::test]
async fn test_created_table_with_long_names_and_text_bound_types() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let records: Vec<TestRecord> = (1..=3)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{}", i),
            timestamp: 1_700_000_000 + i,
        })
        .collect();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");
    ctx.kafka
        .produce_avro_records_with_op(&records[2..], "d")
        .await
        .expect("Failed to produce delete record");

    // Multibyte: Postgres cuts a name at 63 bytes, on a character boundary.
    let long_table = format!("test_{}", "long_täble_name_".repeat(5));
    let long_column = "long_cölumn_name_".repeat(5);
    assert!(long_table.len() > 63 && long_column.len() > 63);
    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms:
  typed:
    type: sql
    primary_key: id,big
    sql: >
      SELECT id, arrow_cast(id, 'UInt64') AS big,
        CASE WHEN id = 2 THEN NULL ELSE arrow_cast(id, 'Decimal128(20, 4)') / 4 END AS amount,
        CASE WHEN id = 2 THEN NULL ELSE to_timestamp(timestamp) END AS seen_at,
        CASE WHEN id = 2 THEN NULL ELSE named_struct('k', value) END AS doc,
        CASE WHEN id = 2 THEN NULL ELSE value END AS "MixedCase",
        value AS "{long_column}", _gs_op
      FROM kafka_source

sinks:
  pg_sink:
    type: postgres
    from: typed
    table: {long_table}
    schema: public
    primary_key: id,big
    on_conflict: update
    parallelism: 2
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(4)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let rows = ctx
        .postgres
        .query_rows_as_text(&format!(
            r#"SELECT id::text, big::text, (amount = 0.25)::text,
               (seen_at = timestamp '2023-11-14 22:13:21')::text, doc ->> 'k', "MixedCase",
               "{long_column}" FROM public."{long_table}" ORDER BY id"#
        ))
        .await
        .expect("Failed to query");
    assert_eq!(
        rows,
        vec![
            vec!["1", "1", "true", "true", "value_1", "value_1", "value_1"],
            vec!["2", "2", "NULL", "NULL", "NULL", "NULL", "value_2"],
        ]
    );
}

/// A database user with no `CREATE` privilege writes to a schema and a table
/// that exist.
#[tokio::test]
async fn test_user_without_create_privilege_writes_to_an_existing_table() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let role = format!("e2e_writer_{}", &ctx.test_id[..8]);
    for sql in [
        format!(r#"CREATE ROLE "{role}" LOGIN PASSWORD 'e2e_writer'"#),
        "CREATE SCHEMA app".to_string(),
        r#"CREATE TABLE app.test_no_create (id bigint PRIMARY KEY, value text, "timestamp" bigint)"#
            .to_string(),
        format!(r#"GRANT USAGE ON SCHEMA app TO "{role}""#),
        format!(r#"GRANT SELECT, INSERT, UPDATE, DELETE ON app.test_no_create TO "{role}""#),
    ] {
        ctx.postgres.execute(&sql).await.expect(&sql);
    }

    let records: Vec<TestRecord> = (1..=3)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_no_create
    schema: app
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    let result = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(3)
                .env("STREAMLING__POSTGRES_SINK__USER", &role)
                .env("STREAMLING__POSTGRES_SINK__PASS", "e2e_writer"),
        )
        .await;
    let count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM app.test_no_create")
        .await;

    // A role is not part of the test database: drop it before any assert.
    for sql in [
        format!(r#"DROP OWNED BY "{role}""#),
        format!(r#"DROP ROLE "{role}""#),
    ] {
        ctx.postgres.execute(&sql).await.expect(&sql);
    }

    assert!(result.expect("Streamling execution failed").success());
    assert_eq!(count.expect("Failed to query count"), 3);
}

/// Two keys of one batch that differ only by NUL characters are one key in
/// Postgres: the sink writes one row, the later one.
#[tokio::test]
async fn test_keys_that_differ_only_by_nul_are_one_row() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TEXT_SCHEMA)
        .await
        .expect("Failed to register schema");

    let mut later = text_record("dup\0");
    later.code = "last".to_string();
    // The record limit counts rows after deduplication: the third record
    // lets the pipeline reach it when the first two are one row.
    ctx.kafka
        .produce_avro_records(&[text_record("dup"), later, text_record("other")])
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  pg_sink:
    type: postgres
    from: kafka_source
    table: test_nul_keys
    schema: public
    primary_key: id
    on_conflict: update
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline(&pipeline, 2)
        .await
        .expect("Streamling execution failed");
    assert!(status.success());

    let rows: Vec<(String, String)> = ctx
        .postgres
        .query("SELECT id, code FROM public.test_nul_keys WHERE id <> 'other'")
        .await
        .expect("Failed to query");
    assert_eq!(rows, vec![("dup".to_string(), "last".to_string())]);
}
