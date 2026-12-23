//! Kafka to ClickHouse sink e2e tests.
//!
//! These tests verify that streamling can correctly read from Kafka and write to ClickHouse.
//!
//! ## Test Scenarios
//!
//! | Test                           | Description                                          |
//! |--------------------------------|------------------------------------------------------|
//! | `test_basic_kafka_to_clickhouse` | Basic Kafka → ClickHouse data flow                  |
//! | `test_multiple_batches`        | Multiple batch processing (100 records)              |
//! | `test_schema_override`         | Int64 → DateTime64 type conversion                   |
//! | `test_is_deleted_injection`    | Verifies is_deleted column is injected for CDC       |
//! | `test_deduplication`           | Primary key based deduplication (ReplacingMergeTree) |
//! | `test_sink_batch_size_from_env_drives_flush` | STREAMLING__CLICKHOUSE_SINK__BATCH_SIZE reaches the rebatcher |
//! | `test_sink_byte_limit_drives_flush` | Wide rows flush on materialized bytes when `batch_size` is never reached |
//! | `test_mirror_table_*`, `test_*_versioned_by_column_*` | Writes into tables with the DDL of a Mirror pipeline |

use clickhouse::Row;
use serde::{Deserialize, Serialize};
use streamling_e2e::{init_tracing, PipelineOpts, TestContext, TestContextOptions};

/// Test record structure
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

/// Helper to build ClickHouse sink env vars
fn clickhouse_env(ctx: &TestContext) -> Vec<(String, String)> {
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");
    vec![
        (
            "STREAMLING__CLICKHOUSE_SINK__URL".to_string(),
            ctx.config.clickhouse_url.clone(),
        ),
        (
            "STREAMLING__CLICKHOUSE_SINK__DATABASE".to_string(),
            clickhouse.database.clone(),
        ),
        (
            "STREAMLING__CLICKHOUSE_SINK__USER".to_string(),
            "default".to_string(),
        ),
        (
            "STREAMLING__CLICKHOUSE_SINK__PASSWORD".to_string(),
            String::new(),
        ),
    ]
}

// =============================================================================
// Basic Tests
// =============================================================================

/// Basic test: read records from Kafka and write to ClickHouse.
/// Also exercises `compression: gzip` end-to-end against real ClickHouse so
/// we cover the gzip request path (the default is zstd).
#[tokio::test]
async fn test_basic_kafka_to_clickhouse() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    // Register schema and produce test data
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: test_output
    primary_key: id
    compression: gzip
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(10);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    // Verify results in ClickHouse
    let count = clickhouse
        .count("SELECT COUNT(*) FROM test_output")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 10, "Should have 10 records in output table");
}

/// `STREAMLING__CLICKHOUSE_SINK__BATCH_SIZE` must reach the sink's rebatcher.
///
/// Proven by making the size trigger the *only* way rows can be written: the
/// flush interval is pushed out to an hour, so if the env-configured batch size
/// were ignored (the embedded default is 100000, far above the 10 records
/// produced) nothing would ever flush and the pipeline would never reach its
/// record limit. Passing therefore means the override took effect; a regression
/// hangs rather than silently asserting the wrong thing.
#[tokio::test]
async fn test_sink_batch_size_from_env_drives_flush() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    clickhouse
        .execute(
            "CREATE TABLE env_batch_size_test (\
                 id Int64, value String, timestamp Int64, \
                 is_deleted UInt8 DEFAULT 0, insert_time DateTime DEFAULT now() \
             ) ENGINE = ReplacingMergeTree(insert_time) ORDER BY id",
        )
        .await
        .expect("Failed to pre-create sink table");

    let total_records = 10;
    let records: Vec<TestRecord> = (1..=total_records)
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: env_batch_size_test
    primary_key: id
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new()
        .record_limit(total_records as u64)
        .env("STREAMLING__CLICKHOUSE_SINK__BATCH_SIZE", "10")
        .env("STREAMLING__CLICKHOUSE_SINK__BATCH_FLUSH_INTERVAL", "1h")
        .env("STREAMLING__RECORD_BATCH_SIZE", "1");
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM env_batch_size_test")
        .await
        .expect("Failed to query count");
    assert_eq!(
        count, total_records as u64,
        "all rows must be written, which is only possible if the env-configured \
         batch_size (10) drove the flush -- the 1h interval cannot have"
    );
}

/// 300 rows of ~22.5 KB (6.75 MB) against a 1 MiB `max_batch_bytes`: far below
/// `batch_size` (100000), the 1h flush interval, the 1h checkpoint interval
/// (a marker drains the rebatcher) and the default 64 MiB limit. Only the
/// configured byte limit can flush them, so a regression times out.
#[tokio::test]
async fn test_sink_byte_limit_drives_flush() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let records: Vec<TestRecord> = (1..=300)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{:03}", i),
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

transforms:
  wide:
    type: sql
    primary_key: id
    sql: SELECT id, repeat(value, 2500) AS value, timestamp FROM kafka_source

sinks:
  ch_sink:
    type: clickhouse
    from: wide
    table: byte_limit_test
    primary_key: id
    batch_size: 100000
    batch_flush_interval: 1h
"#,
        topic = ctx.kafka_topic,
    );

    // A 1 MiB flush holds ~46 rows, so six flushes pass the limit.
    let record_limit = 250;
    let mut opts = PipelineOpts::new()
        .record_limit(record_limit)
        .env("STREAMLING__MAX_BATCH_BYTES", "1048576")
        .env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "3600");
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM byte_limit_test")
        .await
        .expect("Failed to query count");
    assert!(
        count >= record_limit,
        "only the 1 MiB byte limit can flush before the 1h intervals; wrote {count} rows"
    );
}

// =============================================================================
// Multiple Batches Test
// =============================================================================

/// Test processing multiple batches of records.
/// Uses `compression: lz4` to exercise the lz4 request path against real
/// ClickHouse.
#[tokio::test]
async fn test_multiple_batches() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce 25 records (will span multiple batches with batch_size=5)
    let total_records = 25;
    let records: Vec<TestRecord> = (1..=total_records)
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: test_multi_batch
    primary_key: id
    compression: lz4
    batch_size: 5
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(total_records as u64);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM test_multi_batch")
        .await
        .expect("Failed to query count");

    assert_eq!(
        count, total_records as u64,
        "Should have {} records in output table",
        total_records
    );
}

// =============================================================================
// Schema Override Test
// =============================================================================

/// Record with timestamp fields for schema override test
#[derive(Debug, Clone, Serialize)]
struct TimestampRecord {
    id: i64,
    created_at: i64,
    updated_at: i64,
    value: String,
}

const TIMESTAMP_SCHEMA: &str = r#"{
    "type": "record",
    "name": "TimestampRecord",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "created_at", "type": "long"},
        {"name": "updated_at", "type": "long"},
        {"name": "value", "type": "string"}
    ]
}"#;

/// Test schema override: Int64 → DateTime64 type conversion
#[tokio::test]
async fn test_schema_override() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TIMESTAMP_SCHEMA)
        .await
        .expect("Failed to register schema");

    let base_timestamp = 1700000000i64; // Nov 14, 2023
    let total_records = 5;
    let records: Vec<TimestampRecord> = (0..total_records)
        .map(|i| TimestampRecord {
            id: i,
            created_at: base_timestamp + i * 3600, // Add 1 hour per record
            updated_at: base_timestamp + i * 7200, // Add 2 hours per record
            value: format!("value_{}", i),
        })
        .collect();

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    // Use schema_override to convert Int64 → DateTime64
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: schema_override_output
    primary_key: id
    schema_override:
      created_at: "DateTime64(3)"
      updated_at: "DateTime64(3) CODEC(Delta, ZSTD)"
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(total_records as u64);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    // Verify record count
    let count = clickhouse
        .count("SELECT COUNT(*) FROM schema_override_output")
        .await
        .expect("Failed to query count");
    assert_eq!(
        count, total_records as u64,
        "Should have {} records",
        total_records
    );

    // Verify schema: check that DateTime64 columns were created correctly
    let columns = clickhouse
        .get_column_types("schema_override_output")
        .await
        .expect("Failed to get column types");

    let created_at_type = columns
        .iter()
        .find(|(name, _)| name == "created_at")
        .map(|(_, t)| t.as_str());
    assert!(
        created_at_type == Some("DateTime64(3)"),
        "created_at should be DateTime64(3), got: {:?}",
        created_at_type
    );

    let updated_at_type = columns
        .iter()
        .find(|(name, _)| name == "updated_at")
        .map(|(_, t)| t.as_str());
    assert!(
        updated_at_type == Some("DateTime64(3)"),
        "updated_at should be DateTime64(3), got: {:?}",
        updated_at_type
    );
}

// =============================================================================
// is_deleted Injection Test
// =============================================================================

/// Test that is_deleted column is automatically injected for CDC support
#[tokio::test]
async fn test_is_deleted_injection() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let total_records = 10;
    let records: Vec<TestRecord> = (1..=total_records)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    // All records are inserts (op='c')
    ctx.kafka
        .produce_avro_records_with_op(&records, "c")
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: cdc_test_output
    primary_key: id
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(total_records as u64);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    // Verify record count
    let count = clickhouse
        .count("SELECT COUNT(*) FROM cdc_test_output")
        .await
        .expect("Failed to query count");
    assert_eq!(
        count, total_records as u64,
        "Should have {} records",
        total_records
    );

    // Verify is_deleted column exists and all rows have is_deleted = 0 (inserts)
    let columns = clickhouse
        .get_column_types("cdc_test_output")
        .await
        .expect("Failed to get column types");

    let is_deleted_col = columns.iter().find(|(name, _)| name == "is_deleted");
    assert!(
        is_deleted_col.is_some(),
        "is_deleted column should be automatically added"
    );
    assert_eq!(
        is_deleted_col.unwrap().1,
        "UInt8",
        "is_deleted should be UInt8"
    );

    // Verify all records have is_deleted = 0
    let deleted_count = clickhouse
        .count("SELECT COUNT(*) FROM cdc_test_output WHERE is_deleted = 1")
        .await
        .expect("Failed to query deleted count");
    assert_eq!(deleted_count, 0, "All records should have is_deleted = 0");
}

// =============================================================================
// Deduplication Test (ReplacingMergeTree behavior)
// =============================================================================

/// Test deduplication with primary key (ReplacingMergeTree).
/// Like every test in this file that omits `compression:`, this exercises the
/// default codec (zstd) end-to-end against real ClickHouse.
#[tokio::test]
async fn test_deduplication() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce records with duplicate IDs - later records should replace earlier ones
    let records = vec![
        TestRecord {
            id: 1,
            value: "first_1".to_string(),
            timestamp: 100,
        },
        TestRecord {
            id: 2,
            value: "first_2".to_string(),
            timestamp: 200,
        },
        TestRecord {
            id: 1,
            value: "updated_1".to_string(),
            timestamp: 300,
        }, // Duplicate, should replace
        TestRecord {
            id: 3,
            value: "first_3".to_string(),
            timestamp: 400,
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: dedup_test_output
    primary_key: id
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(2); // 4 records produced
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM dedup_test_output FINAL")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 3, "Should have 3 unique records after deduplication");

    // Verify id=1 has the updated value
    #[derive(Row, Deserialize)]
    struct ResultRow {
        value: String,
    }

    let rows: Vec<ResultRow> = clickhouse
        .query("SELECT value FROM dedup_test_output WHERE id = 1")
        .await
        .expect("Failed to query value");

    assert_eq!(rows.len(), 1, "Should have exactly one row for id=1");
    assert_eq!(
        rows[0].value, "updated_1",
        "id=1 should have updated value after deduplication"
    );
}

// =============================================================================
// Delete Operations Test
// =============================================================================

/// Test delete operations via dbz.op='d' header
#[tokio::test]
async fn test_delete_operations() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce initial records (3 inserts)
    let initial_records = vec![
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
        .produce_avro_records_with_op(&initial_records, "c")
        .await
        .expect("Failed to produce initial records");

    // Produce delete records for id=1 and id=2
    let delete_records = vec![
        TestRecord {
            id: 1,
            value: String::new(),
            timestamp: 0,
        },
        TestRecord {
            id: 2,
            value: String::new(),
            timestamp: 0,
        },
    ];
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: delete_test_output
    primary_key: id
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(initial_records.len() as u64);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    // With ReplacingMergeTree(insert_time, is_deleted), FINAL removes deleted rows entirely
    let active_count = clickhouse
        .count("SELECT COUNT(*) FROM delete_test_output FINAL WHERE is_deleted = 0")
        .await
        .expect("Failed to query active count");
    assert_eq!(
        active_count, 1,
        "Should have 1 active record (id=3) after deletes"
    );

    let deleted_count = clickhouse
        .count("SELECT COUNT(*) FROM delete_test_output FINAL WHERE is_deleted = 1")
        .await
        .expect("Failed to query deleted count");
    assert_eq!(
        deleted_count, 0,
        "Deleted records should be cleaned up by ReplacingMergeTree"
    );
}

// =============================================================================
// Append-Only Mode: false (ALTER TABLE DELETE)
// =============================================================================

/// Test append_only_mode: false — inserts go via INSERT, deletes go via ALTER TABLE DELETE.
/// Unlike the default mode (ReplacingMergeTree with is_deleted), this mode physically removes
/// rows from ClickHouse.
#[tokio::test]
async fn test_append_only_mode_false() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce 3 inserts followed by 1 delete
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
        .produce_avro_records_with_op(&insert_records, "c")
        .await
        .expect("Failed to produce insert records");

    // Delete id=2
    let delete_records = vec![TestRecord {
        id: 2,
        value: String::new(),
        timestamp: 0,
    }];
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: append_only_false_test
    primary_key: id
    append_only_mode: false
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(insert_records.len() as u64);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    // With append_only_mode: false, there should be no is_deleted column
    let columns = clickhouse
        .get_column_types("append_only_false_test")
        .await
        .expect("Failed to get column types");

    let has_is_deleted = columns.iter().any(|(name, _)| name == "is_deleted");
    assert!(
        !has_is_deleted,
        "append_only_mode: false should NOT create an is_deleted column"
    );

    let has_insert_time = columns.iter().any(|(name, _)| name == "insert_time");
    assert!(
        !has_insert_time,
        "append_only_mode: false should NOT create an insert_time column"
    );

    // The DELETE should have physically removed id=2
    let total_count = clickhouse
        .count("SELECT COUNT(*) FROM append_only_false_test")
        .await
        .expect("Failed to query total count");
    assert_eq!(
        total_count, 2,
        "Should have 2 records after DELETE removed id=2"
    );

    // Verify the remaining records are id=1 and id=3
    #[derive(Row, Deserialize)]
    struct IdRow {
        id: i64,
    }

    let mut rows: Vec<IdRow> = clickhouse
        .query("SELECT id FROM append_only_false_test ORDER BY id")
        .await
        .expect("Failed to query rows");

    let ids: Vec<i64> = rows.drain(..).map(|r| r.id).collect();
    assert_eq!(ids, vec![1, 3], "Remaining records should be id=1 and id=3");
}

/// Test append_only_mode: false with updates — updates should be treated as inserts (upserts)
#[tokio::test]
async fn test_append_only_mode_false_with_updates() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Insert 2 records, then update one of them
    let insert_records = vec![
        TestRecord {
            id: 1,
            value: "original".to_string(),
            timestamp: 100,
        },
        TestRecord {
            id: 2,
            value: "value_2".to_string(),
            timestamp: 200,
        },
    ];
    ctx.kafka
        .produce_avro_records_with_op(&insert_records, "c")
        .await
        .expect("Failed to produce insert records");

    // Update id=1
    let update_records = vec![TestRecord {
        id: 1,
        value: "updated".to_string(),
        timestamp: 300,
    }];
    ctx.kafka
        .produce_avro_records_with_op(&update_records, "u")
        .await
        .expect("Failed to produce update records");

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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: append_only_false_update_test
    primary_key: id
    append_only_mode: false
    batch_size: 1
"#,
        topic = ctx.kafka_topic,
    );

    // The sink's record limit counts WRITTEN rows, and with
    // append_only_mode: false rows are deduplicated by primary key within a
    // batch before writing. Depending on how the consumer batches the two
    // produce calls, the 3 input records yield 2 or 3 written rows — no
    // input-based limit is deterministic on its own. Force one record per
    // batch (sink batch_size: 1 + record batch size 1, per the repo test
    // guidance) so every produced record is written and counted, then count
    // them all.
    let mut opts = PipelineOpts::new()
        .record_limit((insert_records.len() + update_records.len()) as u64)
        .env("STREAMLING__RECORD_BATCH_SIZE", "1");
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    // ReplacingMergeTree should deduplicate, keeping the latest version
    let count = clickhouse
        .count("SELECT COUNT(*) FROM append_only_false_update_test FINAL")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 2, "Should have 2 unique records");

    #[derive(Row, Deserialize)]
    struct ValueRow {
        value: String,
    }

    let rows: Vec<ValueRow> = clickhouse
        .query("SELECT value FROM append_only_false_update_test FINAL WHERE id = 1")
        .await
        .expect("Failed to query value");

    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].value, "updated",
        "id=1 should have the updated value"
    );
}

// =============================================================================
// SELECT * EXCEPT with same-name re-add
// =============================================================================

/// `SELECT * EXCEPT (col, _gs_op), <expr> AS col2, <expr> AS _gs_op` — the
/// wildcard excludes a source column and the enriched `_gs_op`, then re-adds
/// computed columns, one under the same name. The sink batch must match the
/// transform's declared schema (no duplicated/leftover columns).
#[tokio::test]
async fn test_select_except_same_name_readd() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Pre-create the sink table WITHOUT the `ts` column: the upstream `*`
    // has widened since the table was created (source schema evolution), so
    // the transform now emits one more column than the table has. The write
    // path must tolerate extra batch columns (project to the table schema),
    // as it did before the DataFusion 54 upgrade.
    clickhouse
        .execute(
            "CREATE TABLE select_except_readd_test (\
                 id Int64, value String, is_deleted UInt8 DEFAULT 0, \
                 insert_time DateTime DEFAULT now() \
             ) ENGINE = ReplacingMergeTree(insert_time) ORDER BY id",
        )
        .await
        .expect("Failed to pre-create sink table");

    let total_records = 4;
    let records: Vec<TestRecord> = (1..=total_records)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{}", i),
            timestamp: 1000 + i,
        })
        .collect();

    ctx.kafka
        .produce_avro_records_with_op(&records, "c")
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

transforms:
  except_transform:
    type: sql
    primary_key: id
    sql: >-
      SELECT * EXCEPT (timestamp, _gs_op), timestamp AS ts,
      CASE WHEN _gs_op = 'c' THEN 'i' ELSE _gs_op END AS _gs_op
      FROM kafka_source

sinks:
  ch_sink:
    type: clickhouse
    from: except_transform
    table: select_except_readd_test
    primary_key: id
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(total_records as u64);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");

    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM select_except_readd_test FINAL")
        .await
        .expect("Failed to query count");
    assert_eq!(count, total_records as u64, "all rows written");

    // Value-level check: by-name pairing must not mislabel the surviving
    // columns when the extra one is dropped.
    #[derive(Row, Deserialize)]
    struct OutRow {
        id: i64,
        value: String,
    }
    let rows: Vec<OutRow> = clickhouse
        .query("SELECT id, value FROM select_except_readd_test FINAL ORDER BY id")
        .await
        .expect("Failed to query rows");
    let got: Vec<(i64, &str)> = rows.iter().map(|r| (r.id, r.value.as_str())).collect();
    assert_eq!(
        got,
        vec![
            (1, "value_1"),
            (2, "value_2"),
            (3, "value_3"),
            (4, "value_4")
        ],
        "surviving columns must keep their own data"
    );
}

// =============================================================================
// Wide-source EXCEPT shape against a pre-created two-arg ReplacingMergeTree
// =============================================================================

const WIDE_POSITIONS_SCHEMA: &str = r#"{
    "type": "record",
    "name": "topLevelRecord",
    "fields": [
        {"name": "user_addr", "type": "string"},
        {"name": "token_id", "type": "string"},
        {"name": "amount", "type": ["null", "string"], "default": null},
        {"name": "avg_price", "type": ["null", "string"], "default": null},
        {"name": "realized_pnl", "type": ["null", "string"], "default": null},
        {"name": "total_bought", "type": ["null", "string"], "default": null},
        {"name": "last_updated_block", "type": ["null", "long"], "default": null},
        {"name": "_sm_version", "type": "long"},
        {"name": "_sm_deleted", "type": "boolean"}
    ]
}"#;

#[derive(serde::Serialize)]
struct WidePositionRecord {
    user_addr: String,
    token_id: String,
    amount: Option<String>,
    avg_price: Option<String>,
    realized_pnl: Option<String>,
    total_bought: Option<String>,
    last_updated_block: Option<i64>,
    _sm_version: i64,
    _sm_deleted: bool,
}

/// A 9-field source, a 4-way `SELECT * EXCEPT` with a rename and a same-named
/// recomputed `_gs_op`, writing into a pre-created two-argument
/// ReplacingMergeTree(version, is_deleted) table. Mirrors a pipeline shape
/// that fails on DataFusion 54 with "number of columns(9) must match number
/// of fields(8)" raised from inside the engine's sink machinery.
#[tokio::test]
async fn test_wide_source_except_precreated_versioned_table() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(WIDE_POSITIONS_SCHEMA)
        .await
        .expect("Failed to register schema");

    clickhouse
        .execute(
            "CREATE TABLE wide_positions_out (\
                 token_id String, amount Nullable(String), avg_price Nullable(String), \
                 realized_pnl Nullable(String), total_bought Nullable(String), \
                 last_updated_block Nullable(Int64), user String, \
                 is_deleted UInt8, insert_time DateTime DEFAULT now() \
             ) ENGINE = ReplacingMergeTree(insert_time, is_deleted) \
             ORDER BY (user, token_id)",
        )
        .await
        .expect("Failed to pre-create sink table");

    let records: Vec<WidePositionRecord> = (1..=4)
        .map(|i| WidePositionRecord {
            user_addr: format!("0xuser{i}"),
            token_id: format!("token{i}"),
            amount: Some(format!("{i}")),
            avg_price: Some("1.5".to_string()),
            realized_pnl: None,
            total_bought: Some(format!("{i}0")),
            last_updated_block: Some(1000 + i),
            _sm_version: i,
            _sm_deleted: false,
        })
        .collect();

    ctx.kafka
        .produce_avro_records_with_op(&records, "c")
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        r#"
sources:
  user_positions:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: user_addr

transforms:
  positions_transform:
    type: sql
    primary_key: user
    sql: >-
      SELECT * EXCEPT (_sm_version, _sm_deleted, _gs_op, user_addr),
      user_addr AS user,
      CASE WHEN _sm_deleted = false THEN 'i' ELSE 'd' END AS _gs_op
      FROM user_positions

sinks:
  clickhouse_sink:
    type: clickhouse
    from: positions_transform
    table: wide_positions_out
    primary_key: user
"#,
        topic = ctx.kafka_topic,
    );

    let mut opts = PipelineOpts::new().record_limit(4);
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM wide_positions_out FINAL")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 4, "all rows written");
}

// =============================================================================
// Sink parallelism
// =============================================================================

/// `parallelism: N` on a ClickHouse sink now means N concurrent partition write
/// streams fed by a hash exchange on the sink's primary key — it used to mean
/// slicing one accumulated batch N ways inside a single stream.
///
/// The correctness property is unchanged and is what this test pins: keep-last
/// deduplication is only correct when every row of a key reaches one stream, in
/// order. If the exchange were missing (or hashed inconsistently), the two
/// streams would race on id=1 and `updated_1` could lose to `first_1`.
#[tokio::test]
async fn test_deduplication_with_sink_parallelism() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Every id appears twice; the second occurrence must win. Ten keys is
    // enough that both write streams get work with near-certainty.
    const KEYS: i64 = 10;
    let mut records: Vec<TestRecord> = (1..=KEYS)
        .map(|i| TestRecord {
            id: i,
            value: format!("first_{i}"),
            timestamp: i,
        })
        .collect();
    records.extend((1..=KEYS).map(|i| TestRecord {
        id: i,
        value: format!("updated_{i}"),
        timestamp: 1000 + i,
    }));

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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: parallel_dedup_output
    primary_key: id
    parallelism: 2
    batch_size: 1
"#,
        topic = ctx.kafka_topic,
    );

    // The record limit counts WRITTEN rows, and rows are deduplicated by primary
    // key *within a batch* before they reach the sink's counter — so with both
    // versions of a key in one batch, only one is ever counted and a limit of
    // `records.len()` is unreachable. Force one record per batch (sink
    // `batch_size: 1` + record batch size 1, per the repo test guidance) so
    // every produced record is written and counted, and the pipeline stops on
    // its own instead of running to the harness timeout.
    let mut opts = PipelineOpts::new()
        .record_limit(records.len() as u64)
        .env("STREAMLING__RECORD_BATCH_SIZE", "1")
        .timeout(std::time::Duration::from_secs(120));
    for (k, v) in clickhouse_env(&ctx) {
        opts = opts.env(&k, &v);
    }

    let status = ctx
        .run_pipeline_with_opts(&pipeline, opts)
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM parallel_dedup_output FINAL")
        .await
        .expect("Failed to query count");
    assert_eq!(count, KEYS as u64, "one row per key after deduplication");

    #[derive(Row, Deserialize)]
    struct ResultRow {
        id: i64,
        value: String,
    }

    let rows: Vec<ResultRow> = clickhouse
        .query("SELECT id, value FROM parallel_dedup_output FINAL ORDER BY id")
        .await
        .expect("Failed to query rows");

    // Without this the loop below would pass vacuously on an empty result.
    assert_eq!(rows.len(), KEYS as usize, "every key must be present");

    for row in &rows {
        assert_eq!(
            row.value,
            format!("updated_{}", row.id),
            "the later update for id={} must win on its own write stream",
            row.id
        );
    }
}

// =============================================================================
// Tables created by Mirror
// =============================================================================
//
// Mirror creates its append-only tables as
// `ReplacingMergeTree(<version>, is_deleted) ORDER BY (<key>)` with bare
// `name type` columns: no DEFAULT, no Nullable unless an override says so.
// A migrated pipeline writes into that table, so the engine DDL never runs.

async fn run_clickhouse_pipeline(
    ctx: &TestContext,
    pipeline: &str,
    record_limit: u64,
) -> streamling_e2e::Result<std::process::ExitStatus> {
    ctx.run_pipeline_with_opts(pipeline, clickhouse_opts(ctx, record_limit))
        .await
}

/// For a run that is expected to fail: keeps the output of the failed process.
async fn run_clickhouse_pipeline_raw(
    ctx: &TestContext,
    pipeline: &str,
    record_limit: u64,
) -> streamling_e2e::StreamlingOutput {
    ctx.run_pipeline_raw(pipeline, clickhouse_opts(ctx, record_limit))
        .await
        .expect("Streamling did not run to its end")
}

fn clickhouse_opts(ctx: &TestContext, record_limit: u64) -> PipelineOpts {
    let mut opts = PipelineOpts::new()
        .record_limit(record_limit)
        .timeout(std::time::Duration::from_secs(60));
    for (k, v) in clickhouse_env(ctx) {
        opts = opts.env(&k, &v);
    }
    opts
}

/// The version column of a Mirror table is `insert_time DateTime` with no
/// DEFAULT. A row written without it gets version 1970-01-01 and loses the
/// merge against every row Mirror wrote for the same key.
#[tokio::test]
async fn test_mirror_table_rows_win_merge_by_insert_time() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    clickhouse
        .execute(
            "CREATE TABLE mirror_out (\
                 id Int64, value String, timestamp Int64, \
                 insert_time DateTime, is_deleted UInt8 \
             ) ENGINE = ReplacingMergeTree(insert_time, is_deleted) ORDER BY (id)",
        )
        .await
        .expect("Failed to create the Mirror table");
    clickhouse
        .execute(
            "INSERT INTO mirror_out VALUES \
                 (1, 'mirror_1', 100, now(), 0), (2, 'mirror_2', 200, now(), 0)",
        )
        .await
        .expect("Failed to insert the Mirror rows");

    let upserts = vec![
        TestRecord {
            id: 1,
            value: "turbo_1".to_string(),
            timestamp: 101,
        },
        TestRecord {
            id: 3,
            value: "turbo_3".to_string(),
            timestamp: 301,
        },
    ];
    ctx.kafka
        .produce_avro_records_with_op(&upserts, "c")
        .await
        .expect("Failed to produce upserts");
    let deletes = vec![TestRecord {
        id: 2,
        value: String::new(),
        timestamp: 0,
    }];
    ctx.kafka
        .produce_avro_records_with_op(&deletes, "d")
        .await
        .expect("Failed to produce delete");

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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: mirror_out
    primary_key: id
    deduplicate: false
    insert_time_column: insert_time
"#,
        topic = ctx.kafka_topic,
    );

    let status = run_clickhouse_pipeline(&ctx, &pipeline, upserts.len() as u64)
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    // The stamp is the wall clock in seconds: a zero, a value in
    // milliseconds or a value ahead of the server clock is outside the window.
    let stamped_now = clickhouse
        .count(
            "SELECT COUNT(*) FROM mirror_out \
             WHERE insert_time BETWEEN now() - 600 AND now() + 5",
        )
        .await
        .expect("Failed to count stamped rows");
    assert_eq!(
        stamped_now, 5,
        "the 2 Mirror rows and the 3 new rows carry the current time"
    );

    #[derive(Row, Deserialize, Debug, PartialEq)]
    struct IdValue {
        id: i64,
        value: String,
    }
    let rows: Vec<IdValue> = clickhouse
        .query("SELECT id, value FROM mirror_out FINAL ORDER BY id")
        .await
        .expect("Failed to read the final state");
    assert_eq!(
        rows,
        vec![
            IdValue {
                id: 1,
                value: "turbo_1".to_string()
            },
            IdValue {
                id: 3,
                value: "turbo_3".to_string()
            },
        ],
        "the update replaces the Mirror row and the delete hides its key"
    );
}

/// Runs 3 rows through a sink into the table `own_insert_time`, which exists
/// with the column definition `table_column` (or does not exist when that is
/// `None`). `sink_option` is one more line of the sink config. Returns the
/// context, to read the table, and the output of the run.
async fn run_into_own_insert_time(
    table_column: Option<&str>,
    sink_option: &str,
) -> (TestContext, streamling_e2e::StreamlingOutput) {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    if let Some(table_column) = table_column {
        clickhouse
            .execute(&format!(
                "CREATE TABLE own_insert_time (\
                     id Int64, value String, timestamp Int64, is_deleted UInt8, \
                     {table_column} \
                 ) ENGINE = ReplacingMergeTree ORDER BY (id)"
            ))
            .await
            .expect("Failed to create the table");
    }
    let records = three_records();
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: own_insert_time
    primary_key: id
    {sink_option}
"#,
        topic = ctx.kafka_topic,
    );
    let output = run_clickhouse_pipeline_raw(&ctx, &pipeline, records.len() as u64).await;
    (ctx, output)
}

/// How many of the rows of `own_insert_time` carry the current time, and how
/// many rows there are.
async fn rows_stamped_now(ctx: &TestContext) -> (u64, u64) {
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");
    let stamped = clickhouse
        .count(
            "SELECT COUNT(*) FROM own_insert_time \
             WHERE toDateTime(insert_time) BETWEEN now() - 600 AND now() + 5",
        )
        .await
        .expect("Failed to count stamped rows");
    let all = clickhouse
        .count("SELECT COUNT(*) FROM own_insert_time")
        .await
        .expect("Failed to query count");
    (stamped, all)
}

/// A sink without `insert_time_column` never writes `insert_time`, whatever
/// the table declares: the table fills it, here with the type default.
#[tokio::test]
async fn test_sink_without_insert_time_column_leaves_insert_time_to_the_table() {
    for table_column in [
        "insert_time DateTime",
        "insert_time DateTime DEFAULT toDateTime('2001-02-03 04:05:06')",
        "insert_time DateTime MATERIALIZED toDateTime('2001-02-03 04:05:06')",
    ] {
        let (ctx, output) = run_into_own_insert_time(Some(table_column), "").await;
        assert!(output.status.success(), "{table_column}: {}", output.stderr);
        assert_eq!(rows_stamped_now(&ctx).await, (0, 3), "{table_column}");
    }
}

/// With `insert_time_column` the sink writes the wall clock on every row,
/// whatever the type and the default of the column are.
#[tokio::test]
async fn test_insert_time_column_is_written_for_each_column_shape() {
    for table_column in [
        "insert_time DateTime",
        "insert_time DateTime('UTC')",
        "insert_time DateTime64(3)",
        "insert_time Nullable(DateTime)",
        "insert_time DateTime DEFAULT toDateTime('2001-02-03 04:05:06')",
    ] {
        let (ctx, output) =
            run_into_own_insert_time(Some(table_column), "insert_time_column: insert_time").await;
        assert!(output.status.success(), "{table_column}: {}", output.stderr);
        assert_eq!(rows_stamped_now(&ctx).await, (3, 3), "{table_column}");
    }
}

/// A column the sink cannot write is a config error at the start, not an
/// INSERT that fails forever.
#[tokio::test]
async fn test_insert_time_column_that_cannot_be_written_fails_the_start() {
    for (table_column, expected) in [
        (
            "insert_time DateTime MATERIALIZED now()",
            "insert_time_column 'insert_time' of table 'own_insert_time' is MATERIALIZED",
        ),
        (
            "inserted_at DateTime",
            "table 'own_insert_time' has no column 'insert_time' (insert_time_column)",
        ),
    ] {
        let (ctx, output) =
            run_into_own_insert_time(Some(table_column), "insert_time_column: insert_time").await;
        assert!(!output.status.success(), "{table_column}: should fail");
        assert!(
            output.stderr.contains(expected),
            "{table_column}: {}",
            output.stderr
        );
        let rows = ctx
            .clickhouse
            .as_ref()
            .expect("ClickHouse should be enabled")
            .count("SELECT COUNT(*) FROM own_insert_time")
            .await
            .expect("Failed to query count");
        assert_eq!(rows, 0, "{table_column}: no row may be written");
    }
}

/// A table the sink creates has the shape Mirror creates: versioned by the
/// column, which has no default because the sink writes it.
#[tokio::test]
async fn test_insert_time_column_table_is_created_like_a_mirror_table() {
    let (ctx, output) = run_into_own_insert_time(None, "insert_time_column: insert_time").await;
    assert!(output.status.success(), "{}", output.stderr);
    assert_eq!(rows_stamped_now(&ctx).await, (3, 3));

    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");
    let engine: String = clickhouse
        .client()
        .query(
            "SELECT engine_full FROM system.tables \
             WHERE database = currentDatabase() AND name = 'own_insert_time'",
        )
        .fetch_one()
        .await
        .expect("Failed to read the engine");
    assert!(
        engine.starts_with("ReplacingMergeTree(insert_time, is_deleted) ORDER BY id"),
        "{engine}"
    );
    let column: String = clickhouse
        .client()
        .query(
            "SELECT concat(type, '|', default_kind) FROM system.columns \
             WHERE database = currentDatabase() AND table = 'own_insert_time' \
             AND name = 'insert_time'",
        )
        .fetch_one()
        .await
        .expect("Failed to read the column");
    assert_eq!(column, "DateTime|");
}

/// With no `primary_key` on the sink and none upstream, the sink has no key.
#[tokio::test]
async fn test_sink_without_any_primary_key_is_a_config_error() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest

transforms: {{}}

sinks:
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: keyless_out
"#,
        topic = ctx.kafka_topic,
    );
    let output = run_clickhouse_pipeline_raw(&ctx, &pipeline, 1).await;
    assert!(!output.status.success(), "Streamling should fail");
    assert!(
        output
            .stderr
            .contains("has no primary key: set `primary_key` on the sink or on its upstream node"),
        "the error says how to fix the config: {}",
        output.stderr
    );
    // The log line colours the field name, so match the field without them.
    let plain = regex::Regex::new("\x1b\\[[0-9;]*m")
        .expect("valid pattern")
        .replace_all(&output.stderr, "");
    assert!(
        plain.contains("error.internal=false"),
        "a config mistake is a user error: {plain}"
    );
}

const VERSION_BY_TABLE_DDL: &str = "CREATE TABLE version_by_table (\
         id Int64, value String, timestamp Int64, is_deleted UInt8, \
         insert_timestamp DateTime DEFAULT now() \
     ) ENGINE = ReplacingMergeTree(insert_timestamp, is_deleted) ORDER BY (id)";

fn version_by_table_pipeline(topic: &str) -> String {
    format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: version_by_table
    primary_key: id
    version_column_name: insert_timestamp
"#
    )
}

fn three_records() -> Vec<TestRecord> {
    (1..=3)
        .map(|i| TestRecord {
            id: i,
            value: format!("value_{i}"),
            timestamp: i * 100,
        })
        .collect()
}

/// Mirror names the version column in the DDL but never writes it, so a
/// table can be versioned by a column the pipeline does not produce.
#[tokio::test]
async fn test_existing_table_versioned_by_column_absent_from_input() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    clickhouse
        .execute(VERSION_BY_TABLE_DDL)
        .await
        .expect("Failed to create the table");

    let records = three_records();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let status = run_clickhouse_pipeline(
        &ctx,
        &version_by_table_pipeline(&ctx.kafka_topic),
        records.len() as u64,
    )
    .await
    .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    let values: Vec<String> = clickhouse
        .client()
        .query("SELECT value FROM version_by_table FINAL ORDER BY id")
        .fetch_all()
        .await
        .expect("Failed to read the final state");
    assert_eq!(values, ["value_1", "value_2", "value_3"]);

    let versioned_by_table = clickhouse
        .count(
            "SELECT COUNT(*) FROM version_by_table \
             WHERE insert_timestamp BETWEEN now() - 600 AND now()",
        )
        .await
        .expect("Failed to count versioned rows");
    assert_eq!(versioned_by_table, 3, "the table fills its version column");
}

/// A version column that neither the input nor the table has is a mistake in
/// the sink config, also when the table exists.
#[tokio::test]
async fn test_existing_table_without_the_version_column_fails() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    clickhouse
        .execute(&VERSION_BY_TABLE_DDL.replace("insert_timestamp", "inserted_at"))
        .await
        .expect("Failed to create the table");
    let records = three_records();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let output = run_clickhouse_pipeline_raw(
        &ctx,
        &version_by_table_pipeline(&ctx.kafka_topic),
        records.len() as u64,
    )
    .await;
    assert!(!output.status.success(), "Streamling should fail");
    assert!(
        output
            .stderr
            .contains("version_column_name 'insert_timestamp' was not found"),
        "the error names the column: {}",
        output.stderr
    );
    let count = clickhouse
        .count("SELECT COUNT(*) FROM version_by_table")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 0, "no row may be written");
}

/// When the engine has to create the table, a version column that the input
/// does not carry cannot be declared, so the sink must fail and create nothing.
#[tokio::test]
async fn test_missing_table_versioned_by_column_absent_from_input_fails() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    let records = three_records();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let error = run_clickhouse_pipeline(
        &ctx,
        &version_by_table_pipeline(&ctx.kafka_topic),
        records.len() as u64,
    )
    .await
    .expect_err("Streamling should fail");
    assert!(
        error.to_string().contains("exited with status"),
        "Streamling should exit with an error, not time out: {error}"
    );

    let tables = clickhouse
        .list_tables()
        .await
        .expect("Failed to list tables");
    assert!(
        !tables.contains(&"version_by_table".to_string()),
        "no table may be created: {tables:?}"
    );
}

/// A sink with no `primary_key` takes the key of its upstream node.
#[tokio::test]
async fn test_sink_without_primary_key_uses_upstream_key() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    let records = three_records();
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

transforms:
  renamed:
    type: sql
    primary_key: key
    sql: SELECT id AS key, value, _gs_op FROM kafka_source

sinks:
  ch_sink:
    type: clickhouse
    from: renamed
    table: upstream_key_out
"#,
        topic = ctx.kafka_topic,
    );

    let status = run_clickhouse_pipeline(&ctx, &pipeline, records.len() as u64)
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    let count = clickhouse
        .count("SELECT COUNT(*) FROM upstream_key_out FINAL")
        .await
        .expect("Failed to query count");
    assert_eq!(count, 3, "all rows written");

    let sorting_key: String = clickhouse
        .client()
        .query(
            "SELECT sorting_key FROM system.tables \
             WHERE database = currentDatabase() AND name = 'upstream_key_out'",
        )
        .fetch_one()
        .await
        .expect("Failed to read the sorting key");
    assert_eq!(
        sorting_key, "key",
        "the table is ordered by the upstream key"
    );
}

const MIRROR_TYPES_SCHEMA: &str = r#"{
    "type": "record",
    "name": "MirrorTypes",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "gas", "type": "long"},
        {"name": "gas_price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 39, "scale": 0}},
        {"name": "value", "type": {"type": "bytes", "logicalType": "decimal", "precision": 78, "scale": 0}},
        {"name": "subtraces", "type": "long"},
        {"name": "status", "type": "long"},
        {"name": "block_number", "type": "long"},
        {"name": "number", "type": "long"},
        {"name": "nonce", "type": "long"},
        {"name": "block_hash", "type": "string"},
        {"name": "from_address", "type": "string"},
        {"name": "token", "type": "string"},
        {"name": "block_timestamp", "type": "long"},
        {"name": "mined_at", "type": "long"},
        {"name": "seen_at", "type": "long"},
        {"name": "l1_fee", "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 38, "scale": 0}], "default": null},
        {"name": "l1_fee_scalar", "type": ["null", "double"], "default": null},
        {"name": "l1_block_number", "type": ["null", "long"], "default": null},
        {"name": "tx_hash", "type": ["null", "string"], "default": null},
        {"name": "amount_received", "type": ["null", "long"], "default": null},
        {"name": "dst_eid", "type": ["null", "int"], "default": null},
        {"name": "src_eid", "type": ["null", "int"], "default": null},
        {"name": "price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 50, "scale": 18}},
        {"name": "created_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "note", "type": ["null", "string"], "default": null},
        {"name": "counter", "type": ["null", "long"], "default": null},
        {"name": "removed", "type": "boolean"}
    ]
}"#;

/// The override types of the Mirror ClickHouse sinks in production, each on a
/// column of the input type it is used with.
const MIRROR_TYPE_OVERRIDES: &[(&str, &str)] = &[
    ("gas", "UInt128"),
    ("gas_price", "UInt128"),
    ("value", "UInt256"),
    ("subtraces", "UInt256"),
    ("status", "UInt8"),
    ("block_number", "UInt64 CODEC(Delta, ZSTD)"),
    ("number", "UInt64 CODEC(Delta(4), ZSTD)"),
    ("nonce", "UInt64"),
    ("block_hash", "FixedString(66)"),
    ("from_address", "FixedString(42)"),
    ("token", "String"),
    ("block_timestamp", "DateTime CODEC(Delta, ZSTD)"),
    ("mined_at", "DateTime CODEC(Delta(4), ZSTD(1))"),
    ("seen_at", "DateTime"),
    ("l1_fee", "Nullable(UInt128)"),
    ("l1_fee_scalar", "Nullable(Float64)"),
    ("l1_block_number", "Nullable(Int64)"),
    ("tx_hash", "Nullable(String)"),
    ("amount_received", "Nullable(UInt64)"),
    ("dst_eid", "Nullable(Int32)"),
    ("src_eid", "Nullable(UInt32)"),
];

/// Columns with no override get the type Mirror derives from the Flink type.
const MIRROR_DEFAULT_TYPES: &[(&str, &str)] = &[
    ("id", "Int64"),
    ("price", "Decimal(76, 18)"),
    ("created_at", "DateTime"),
    ("note", "String"),
    ("counter", "Int64"),
    ("removed", "UInt8"),
];

fn avro_decimal(unscaled: &str) -> apache_avro::types::Value {
    use std::str::FromStr;
    let unscaled = num_bigint::BigInt::from_str(unscaled).expect("valid integer");
    apache_avro::types::Value::Decimal(apache_avro::Decimal::from(unscaled.to_signed_bytes_be()))
}

fn avro_nullable(value: Option<apache_avro::types::Value>) -> apache_avro::types::Value {
    use apache_avro::types::Value;
    match value {
        Some(value) => Value::Union(1, Box::new(value)),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn mirror_types_record(id: i64, with_nullables: bool) -> apache_avro::types::Value {
    use apache_avro::types::Value;
    let nullable = |value: Value| avro_nullable(with_nullables.then_some(value));
    let text = |s: &str| Value::String(s.to_string());
    Value::Record(
        [
            ("id", Value::Long(id)),
            ("gas", Value::Long(21000)),
            (
                "gas_price",
                avro_decimal("340282366920938463463374607431768211455"),
            ),
            (
                "value",
                avro_decimal(
                    "115792089237316195423570985008687907853269984665640564039457584007913129639935",
                ),
            ),
            ("subtraces", Value::Long(3)),
            ("status", Value::Long(1)),
            ("block_number", Value::Long(18_000_000)),
            ("number", Value::Long(18_000_001)),
            ("nonce", Value::Long(7)),
            ("block_hash", text(&format!("0x{}", "ab".repeat(32)))),
            ("from_address", text(&format!("0x{}", "cd".repeat(20)))),
            ("token", text("USDC")),
            ("block_timestamp", Value::Long(1_700_000_000)),
            ("mined_at", Value::Long(1_700_000_001)),
            ("seen_at", Value::Long(1_700_000_002)),
            ("l1_fee", nullable(avro_decimal("123456789012345678901"))),
            ("l1_fee_scalar", nullable(Value::Double(0.684))),
            ("l1_block_number", nullable(Value::Long(17_999_999))),
            ("tx_hash", nullable(text("0xfeed"))),
            ("amount_received", nullable(Value::Long(5))),
            ("dst_eid", nullable(Value::Int(30101))),
            ("src_eid", nullable(Value::Int(30102))),
            ("price", avro_decimal("1500000000000000000")),
            ("created_at", Value::TimestampMillis(1_700_000_003_000)),
            ("note", nullable(text("first"))),
            ("counter", nullable(Value::Long(9))),
            ("removed", Value::Boolean(true)),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect(),
    )
}

/// Writes every input type of the production sinks into a table with the
/// Mirror DDL, and reads each value back as ClickHouse returns it.
#[tokio::test]
async fn test_mirror_table_type_matrix() {
    init_tracing();

    let ctx = TestContext::with_options(TestContextOptions::new().with_clickhouse())
        .await
        .expect("Failed to create test context");
    let clickhouse = ctx
        .clickhouse
        .as_ref()
        .expect("ClickHouse should be enabled");

    let columns = MIRROR_DEFAULT_TYPES
        .iter()
        .chain(MIRROR_TYPE_OVERRIDES)
        .map(|(name, column_type)| format!("`{name}` {column_type}"))
        .collect::<Vec<_>>()
        .join(", ");
    clickhouse
        .execute(&format!(
            "CREATE TABLE mirror_types ({columns}, `insert_time` DateTime, `is_deleted` UInt8) \
             ENGINE = ReplacingMergeTree(insert_time, is_deleted) ORDER BY (id)"
        ))
        .await
        .expect("Failed to create the Mirror table");

    ctx.kafka
        .produce_avro_value(MIRROR_TYPES_SCHEMA, mirror_types_record(1, true))
        .await
        .expect("Failed to produce the full record");
    ctx.kafka
        .produce_avro_value(MIRROR_TYPES_SCHEMA, mirror_types_record(2, false))
        .await
        .expect("Failed to produce the record with NULL values");

    let schema_override = MIRROR_TYPE_OVERRIDES
        .iter()
        .map(|(name, column_type)| format!("      {name}: \"{column_type}\""))
        .collect::<Vec<_>>()
        .join("\n");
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
  ch_sink:
    type: clickhouse
    from: kafka_source
    table: mirror_types
    append_only_mode: true
    insert_time_column: insert_time
    deduplicate: false
    compact_decimals: true
    schema_override:
{schema_override}
"#,
        topic = ctx.kafka_topic,
    );

    let status = run_clickhouse_pipeline(&ctx, &pipeline, 2)
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    let rows: Vec<String> = clickhouse
        .client()
        .query(
            "SELECT formatRow('JSONEachRow', * EXCEPT (insert_time)) \
             FROM mirror_types FINAL ORDER BY id",
        )
        .fetch_all()
        .await
        .expect("Failed to read the rows");
    let rows: Vec<serde_json::Value> = rows
        .iter()
        .map(|row| serde_json::from_str(row).expect("row is JSON"))
        .collect();

    let full = serde_json::json!({
        "id": "1",
        "price": 1.5,
        "created_at": "2023-11-14 22:13:23",
        "note": "first",
        "counter": "9",
        "removed": 1,
        "gas": "21000",
        "gas_price": "340282366920938463463374607431768211455",
        "value": "115792089237316195423570985008687907853269984665640564039457584007913129639935",
        "subtraces": "3",
        "status": 1,
        "block_number": "18000000",
        "number": "18000001",
        "nonce": "7",
        "block_hash": format!("0x{}", "ab".repeat(32)),
        "from_address": format!("0x{}", "cd".repeat(20)),
        "token": "USDC",
        "block_timestamp": "2023-11-14 22:13:20",
        "mined_at": "2023-11-14 22:13:21",
        "seen_at": "2023-11-14 22:13:22",
        "l1_fee": "123456789012345678901",
        "l1_fee_scalar": 0.684,
        "l1_block_number": "17999999",
        "tx_hash": "0xfeed",
        "amount_received": "5",
        "dst_eid": 30101,
        "src_eid": 30102,
        "is_deleted": 0
    });
    // A NULL lands as NULL in a Nullable column and as the type default in
    // the columns Mirror declares without Nullable.
    let mut with_nulls = full.clone();
    with_nulls["id"] = "2".into();
    with_nulls["note"] = "".into();
    with_nulls["counter"] = "0".into();
    for column in [
        "l1_fee",
        "l1_fee_scalar",
        "l1_block_number",
        "tx_hash",
        "amount_received",
        "dst_eid",
        "src_eid",
    ] {
        with_nulls[column] = serde_json::Value::Null;
    }
    assert_eq!(rows, vec![full, with_nulls]);
}
