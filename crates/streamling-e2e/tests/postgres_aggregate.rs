//! PostgreSQL aggregation sink e2e tests.
//!
//! These tests verify that streamling can correctly read from Kafka and perform aggregations
//! while writing to PostgreSQL.

use serde::Serialize;
use streamling_e2e::{init_tracing, PipelineOpts, TestContext};

// ============================================================================
// Test Record Types
// ============================================================================

#[derive(Debug, Clone, Serialize)]
struct Transfer {
    id: i64,
    account: String,
    amount: i64,
}

const TRANSFER_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Transfer",
    "doc": "{\"primaryKeys\":[\"id\"]}",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "account", "type": "string"},
        {"name": "amount", "type": "long"}
    ]
}"#;

// ============================================================================
// Scenario: Basic Aggregation with Inserts and Deletes
// ============================================================================

/// Test basic aggregation with inserts and deletes
///
/// Test data:
/// - alice: +100 (id=1, insert), +50 (id=2, insert), -30 (id=3, delete) = 120
/// - bob: +200 (id=4, insert), +75 (id=5, insert), -100 (id=6, delete), -50 (id=7, delete) = 125
#[tokio::test]
async fn test_basic_aggregation_with_inserts_and_deletes() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce insert records
    let insert_records = vec![
        Transfer {
            id: 1,
            account: "alice".to_string(),
            amount: 100,
        },
        Transfer {
            id: 2,
            account: "alice".to_string(),
            amount: 50,
        },
        Transfer {
            id: 4,
            account: "bob".to_string(),
            amount: 200,
        },
        Transfer {
            id: 5,
            account: "bob".to_string(),
            amount: 75,
        },
        Transfer {
            id: 8,
            account: "alice".to_string(),
            amount: 0,
        },
    ];

    ctx.kafka
        .produce_avro_records(&insert_records)
        .await
        .expect("Failed to produce insert records");

    // Produce delete records
    let delete_records = vec![
        Transfer {
            id: 3,
            account: "alice".to_string(),
            amount: 30,
        },
        Transfer {
            id: 6,
            account: "bob".to_string(),
            amount: 100,
        },
        Transfer {
            id: 7,
            account: "bob".to_string(),
            amount: 50,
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
  postgres_agg:
    type: postgres_aggregate
    from: kafka_source
    landing_table: transfers
    agg_table: account_balances
    schema: streamling
    batch_flush_interval: 1s
    batch_size: 10
    primary_key: id
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(8)
                .env("STREAMLING__RECORD_BATCH_SIZE", "10")
                .env("STREAMLING__RECORD_BATCH_INTERVAL_MS", "1000"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Verify landing table (append-only with composite PK)
    let landing_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.transfers")
        .await
        .expect("Failed to count landing table rows");

    assert_eq!(
        landing_count, 8,
        "Landing table should have exactly 8 rows (unique id+op combinations)"
    );

    // Verify _gs_op column exists in landing table
    let has_gs_op: Vec<(bool,)> = ctx
        .postgres
        .query(
            r#"SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'streamling'
                AND table_name = 'transfers'
                AND column_name = '_gs_op'
            )"#,
        )
        .await
        .expect("Failed to check _gs_op column");

    assert!(
        has_gs_op[0].0,
        "Landing table should have _gs_op column in append-only mode"
    );

    // Verify composite primary key exists
    let pk_columns: Vec<(String,)> = ctx
        .postgres
        .query(
            r#"SELECT a.attname
            FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = '"streamling"."transfers"'::regclass AND i.indisprimary
            ORDER BY a.attnum"#,
        )
        .await
        .expect("Failed to fetch primary key columns");

    let pk_col_names: Vec<String> = pk_columns.iter().map(|(name,)| name.clone()).collect();
    assert!(
        pk_col_names.contains(&"id".to_string()) && pk_col_names.contains(&"_gs_op".to_string()),
        "Landing table should have composite PK (id, _gs_op), got: {:?}",
        pk_col_names
    );

    // Verify aggregation table
    let agg_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.account_balances")
        .await
        .expect("Failed to count aggregation table rows");

    assert_eq!(agg_count, 2, "Aggregation table should have 2 accounts");

    // Verify alice's balance: +100 (insert), +50 (insert), -30 (delete) = 120
    let alice_balance: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT account, balance FROM streamling.account_balances WHERE account = 'alice'")
        .await
        .expect("Failed to fetch alice's balance");

    assert_eq!(alice_balance.len(), 1);
    assert_eq!(
        alice_balance[0].1, 120,
        "Alice's balance should be 120 (100 + 50 - 30)"
    );

    // Verify bob's balance: +200 (insert), +75 (insert), -100 (delete), -50 (delete) = 125
    let bob_balance: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT account, balance FROM streamling.account_balances WHERE account = 'bob'")
        .await
        .expect("Failed to fetch bob's balance");

    assert_eq!(bob_balance.len(), 1);
    assert_eq!(
        bob_balance[0].1, 125,
        "Bob's balance should be 125 (200 + 75 - 100 - 50)"
    );
}

// ============================================================================
// Scenario: Deduplication
// ============================================================================

/// Test that duplicate records (same primary key and operation) are deduplicated
///
/// Test data:
/// - Send id=1, alice, 100 (insert) THREE times
/// - Send id=2, bob, 50 (insert) TWO times
/// - Expected: alice=100 (not 300), bob=50 (not 100)
#[tokio::test]
async fn test_aggregation_deduplication() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Produce duplicate records - same id and operation sent multiple times
    let records = vec![
        // alice's transfer sent 3 times (should be deduplicated to 1)
        Transfer {
            id: 1,
            account: "alice".to_string(),
            amount: 100,
        },
        Transfer {
            id: 1,
            account: "alice".to_string(),
            amount: 100,
        },
        Transfer {
            id: 1,
            account: "alice".to_string(),
            amount: 100,
        },
        // bob's transfer sent 2 times (should be deduplicated to 1)
        Transfer {
            id: 2,
            account: "bob".to_string(),
            amount: 50,
        },
        Transfer {
            id: 2,
            account: "bob".to_string(),
            amount: 50,
        },
    ];

    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    // batch size 1 is needed to avoid built-in deduplication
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
  postgres_agg:
    type: postgres_aggregate
    from: kafka_source
    landing_table: transfers_dedup
    agg_table: balances_dedup
    schema: streamling
    batch_flush_interval: 1s
    batch_size: 1
    primary_key: id
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
"#,
        topic = ctx.kafka_topic,
    );

    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(5)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1")
                .env("STREAMLING__RECORD_BATCH_INTERVAL_MS", "1000"),
        )
        .await
        .expect("Streamling execution failed");

    assert!(status.success());

    // Verify landing table has only 2 rows (deduplicated by id+_gs_op)
    let landing_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.transfers_dedup")
        .await
        .expect("Failed to count landing table rows");

    assert_eq!(
        landing_count, 2,
        "Landing table should have 2 rows after deduplication (not 5)"
    );

    // Verify aggregation table has 2 accounts
    let agg_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.balances_dedup")
        .await
        .expect("Failed to count aggregation table rows");

    assert_eq!(agg_count, 2, "Aggregation table should have 2 accounts");

    // Verify alice's balance is 100 (not 300 from triple-counting)
    let alice_balance: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT account, balance FROM streamling.balances_dedup WHERE account = 'alice'")
        .await
        .expect("Failed to fetch alice's balance");

    assert_eq!(alice_balance.len(), 1);
    assert_eq!(
        alice_balance[0].1, 100,
        "Alice's balance should be 100 (deduplicated, not 300)"
    );

    // Verify bob's balance is 50 (not 100 from double-counting)
    let bob_balance: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT account, balance FROM streamling.balances_dedup WHERE account = 'bob'")
        .await
        .expect("Failed to fetch bob's balance");

    assert_eq!(bob_balance.len(), 1);
    assert_eq!(
        bob_balance[0].1, 50,
        "Bob's balance should be 50 (deduplicated, not 100)"
    );
}

// ============================================================================
// Parallel writes into the landing table
// ============================================================================

/// `parallelism` on an aggregation sink widens the write into the *landing*
/// table, keyed on the primary key. The aggregate table is maintained by a
/// Postgres trigger, so concurrent inserts whose rows fall in the same
/// `group_by` bucket contend on that row — the aggregate must still come out
/// exact, which is what this pins.
#[tokio::test]
async fn test_aggregation_with_sink_parallelism() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");

    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register schema");

    // Two accounts, so both write streams end up touching the same aggregate
    // rows and the trigger is genuinely exercised under concurrency.
    const TRANSFERS: i64 = 20;
    let records: Vec<Transfer> = (1..=TRANSFERS)
        .map(|i| Transfer {
            id: i,
            account: if i % 2 == 0 { "alice" } else { "bob" }.to_string(),
            amount: i,
        })
        .collect();
    let expected_alice: i64 = (1..=TRANSFERS).filter(|i| i % 2 == 0).sum();
    let expected_bob: i64 = (1..=TRANSFERS).filter(|i| i % 2 != 0).sum();

    ctx.kafka
        .produce_avro_records_keyed(&records, |r| r.id.to_string())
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
  postgres_agg:
    type: postgres_aggregate
    from: kafka_source
    landing_table: parallel_transfers
    agg_table: parallel_balances
    schema: streamling
    batch_flush_interval: 1s
    batch_size: 1
    primary_key: id
    parallelism: 2
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
"#,
        topic = ctx.kafka_topic,
    );

    // Every id is distinct, so in-batch dedup collapses nothing and the limit is
    // reachable; `batch_size: 1` keeps it that way regardless of how the two
    // streams batch.
    let status = ctx
        .run_pipeline_with_opts(
            &pipeline,
            PipelineOpts::new()
                .record_limit(TRANSFERS as u64)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1")
                .timeout(std::time::Duration::from_secs(120)),
        )
        .await
        .expect("Streamling execution failed");
    assert!(status.success(), "Streamling should exit successfully");

    let landing_count = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.parallel_transfers")
        .await
        .expect("Failed to count landing table rows");
    assert_eq!(
        landing_count, TRANSFERS,
        "every transfer must reach the landing table across both write streams"
    );

    // The trigger's sums must be exact: a lost or double-counted insert under
    // concurrency would show up here even though the row count above matched.
    let balances: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT account, balance FROM streamling.parallel_balances ORDER BY account")
        .await
        .expect("Failed to query balances");

    assert_eq!(
        balances,
        vec![
            ("alice".to_string(), expected_alice),
            ("bob".to_string(), expected_bob)
        ],
        "aggregate totals must be exact under concurrent inserts"
    );
}

// ============================================================================
// Replay after a hard kill
// ============================================================================

/// Rows that a restart reads again count once, however many checkpoints the
/// new run finalizes before it reaches them. Every update of their keys after
/// that counts. The second run reads a topic of its own, so the test decides
/// when the replay comes.
#[tokio::test]
async fn test_replayed_rows_count_once_and_their_updates_count() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");
    let replay = ctx
        .create_kafka_topic("replay")
        .await
        .expect("Failed to create the replay topic");
    for topic in [&ctx.kafka, &replay] {
        topic
            .register_schema(TRANSFER_SCHEMA)
            .await
            .expect("Failed to register schema");
    }
    let transfers = |amount: i64| -> Vec<Transfer> {
        (1..=5)
            .map(|id| Transfer {
                id,
                account: "alice".to_string(),
                amount,
            })
            .collect()
    };
    let pipeline = |topic: &str| {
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
  postgres_agg:
    type: postgres_aggregate
    from: kafka_source
    landing_table: replayed_transfers
    agg_table: replayed_balances
    schema: streamling
    batch_flush_interval: 100ms
    batch_size: 100
    primary_key: id
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
"#
        )
    };

    ctx.kafka
        .produce_avro_records(&transfers(10))
        .await
        .expect("Failed to produce records");
    // No checkpoint finalizes before the harness kills this run.
    let _ = ctx
        .run_pipeline_with_opts(
            &pipeline(&ctx.kafka_topic),
            PipelineOpts::new()
                .timeout(std::time::Duration::from_secs(10))
                .env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "3600"),
        )
        .await;
    let balance = async || -> Vec<(i64,)> {
        ctx.postgres
            .query("SELECT balance FROM streamling.replayed_balances")
            .await
            .expect("Failed to query the balance")
    };
    assert_eq!(balance().await, [(50,)], "the first run wrote every row");

    let second_pipeline = pipeline(&replay.topic);
    let second_run = ctx.run_pipeline_with_opts(
        &second_pipeline,
        PipelineOpts::new()
            .timeout(std::time::Duration::from_secs(25))
            // The killed run still holds its place in the consumer group.
            .env("STREAMLING__KAFKA_SOURCE__CONSUMER_GROUP_ID", &replay.topic)
            .env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "2"),
    );
    let late_rows = async {
        let checkpoints = std::time::Duration::from_secs(5);
        tokio::time::sleep(2 * checkpoints).await;
        replay
            .produce_avro_records(&transfers(10))
            .await
            .expect("Failed to produce records");
        let mut balances = Vec::new();
        for amount in [10, 20] {
            tokio::time::sleep(checkpoints).await;
            balances.push(balance().await);
            for (op, amount) in [("d", amount), ("c", amount + 10)] {
                replay
                    .produce_avro_records_with_op(&transfers(amount), op)
                    .await
                    .expect("Failed to produce records");
            }
        }
        balances
    };
    let (_, balances) = tokio::join!(second_run, late_rows);

    assert_eq!(balances[0], [(50,)], "the replayed rows count once");
    assert_eq!(balances[1], [(100,)], "the first update of a replayed key");
    assert_eq!(balance().await, [(150,)], "the second one");
    let landing_rows = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.replayed_transfers")
        .await
        .expect("Failed to count landing table rows");
    assert_eq!(landing_rows, 0, "every row is finalized");
}

// ============================================================================
// A start while another process writes
// ============================================================================

/// A pipeline that lands transfers and sums them per account.
#[cfg(unix)]
fn balances_pipeline(topic: &str, name: &str, batch_flush_interval: &str) -> String {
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
  postgres_agg:
    type: postgres_aggregate
    from: kafka_source
    landing_table: {name}_transfers
    agg_table: {name}_balances
    schema: streamling
    batch_flush_interval: {batch_flush_interval}
    batch_size: 100
    primary_key: id
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
"#
    )
}

/// In a rolling update, a partition comes from a process that landed rows which
/// no checkpoint covers yet. The new one reads them again, some checkpoints
/// later, and they count once.
#[cfg(unix)]
#[tokio::test]
async fn test_rows_that_another_process_landed_count_once() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");
    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register schema");
    let transfers: Vec<_> = (1..=5)
        .map(|id| Transfer {
            id,
            account: "alice".to_string(),
            amount: 10,
        })
        .collect();
    let checkpoints = std::time::Duration::from_secs(5);
    let take_over = async {
        let table = "SELECT COUNT(*) FROM pg_tables WHERE tablename = 'handed_over_transfers'";
        while ctx.postgres.count(table).await.expect("Failed to query") == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        // The process starts to finalize checkpoints before the rows land.
        tokio::time::sleep(checkpoints).await;
        ctx.postgres
            .execute(
                "INSERT INTO streamling.handed_over_transfers
                     (id, account, amount, _gs_op, _gs_checkpoint_epoch)
                 SELECT id, 'alice', 10, 'i',
                     (extract(epoch FROM clock_timestamp()) * 1000000000)::bigint
                 FROM generate_series(1, 5) id",
            )
            .await
            .expect("Failed to land the rows of the other process");
        tokio::time::sleep(checkpoints).await;
        ctx.kafka
            .produce_avro_records(&transfers)
            .await
            .expect("Failed to produce records");
        tokio::time::sleep(checkpoints).await;
    };
    ctx.run_pipeline_with_sigterm_when(
        &balances_pipeline(&ctx.kafka_topic, "handed_over", "100ms"),
        PipelineOpts::new().env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "2"),
        take_over,
        std::time::Duration::from_secs(30),
    )
    .await
    .expect("Streamling execution failed");

    let balance: Vec<(i64,)> = ctx
        .postgres
        .query("SELECT balance FROM streamling.handed_over_balances")
        .await
        .expect("Failed to query the balance");
    assert_eq!(balance, [(50,)]);
    let landing_rows = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.handed_over_transfers")
        .await
        .expect("Failed to count landing table rows");
    assert_eq!(landing_rows, 0, "the replay made them rows of this process");
}

/// The rows that the last marker flushes are finalized with it. No replay would
/// reach them, so a later insert of their keys would not count if they stayed.
#[cfg(unix)]
#[tokio::test]
async fn test_a_clean_stop_leaves_no_landed_row() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");
    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register schema");
    let transfers: Vec<_> = (1..=5)
        .map(|id| Transfer {
            id,
            account: "alice".to_string(),
            amount: 10,
        })
        .collect();
    ctx.kafka
        .produce_avro_records(&transfers)
        .await
        .expect("Failed to produce records");
    ctx.run_pipeline_with_sigterm(
        &balances_pipeline(&ctx.kafka_topic, "stopped", "1h"),
        PipelineOpts::new()
            .env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "3600")
            .env("STREAMLING__DRAIN_POLICY", "drain"),
        std::time::Duration::from_secs(15),
        std::time::Duration::from_secs(30),
    )
    .await
    .expect("Streamling execution failed");

    let balance: Vec<(i64,)> = ctx
        .postgres
        .query("SELECT balance FROM streamling.stopped_balances")
        .await
        .expect("Failed to query the balance");
    assert_eq!(balance, [(50,)]);
    let landing_rows = ctx
        .postgres
        .count("SELECT COUNT(*) FROM streamling.stopped_transfers")
        .await
        .expect("Failed to count landing table rows");
    assert_eq!(landing_rows, 0);
}

/// The pipeline starts again while a second writer keeps landing rows, as the
/// previous instance does in a rolling update. Every start replaces the trigger
/// that counts them, and Postgres is slow to create the new one.
#[tokio::test]
async fn test_rows_landed_during_a_start_count() {
    init_tracing();

    let ctx = TestContext::new()
        .await
        .expect("Failed to create test context");
    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register schema");
    let transfer = Transfer {
        id: 0,
        account: "alice".to_string(),
        amount: 1,
    };
    ctx.kafka
        .produce_avro_records(&[transfer])
        .await
        .expect("Failed to produce records");
    let pipeline = format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {}
    starting_offsets: earliest
    primary_key: id

transforms: {{}}

sinks:
  postgres_agg:
    type: postgres_aggregate
    from: kafka_source
    landing_table: shared_transfers
    agg_table: shared_balances
    schema: streamling
    primary_key: id
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
"#,
        ctx.kafka_topic
    );
    let opts = || PipelineOpts::new().timeout(std::time::Duration::from_secs(8));
    let _ = ctx.run_pipeline_with_opts(&pipeline, opts()).await;

    for statement in [
        "CREATE FUNCTION slow_ddl() RETURNS event_trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM pg_sleep(1); END $$",
        "CREATE EVENT TRIGGER slow_ddl ON ddl_command_start
             WHEN TAG IN ('CREATE TRIGGER') EXECUTE FUNCTION slow_ddl()",
    ] {
        ctx.postgres
            .execute(statement)
            .await
            .expect("Failed to slow down CREATE TRIGGER");
    }
    let mut landed = 0;
    let write = async {
        loop {
            landed += 1;
            let row = format!(
                "INSERT INTO streamling.shared_transfers (id, account, amount, _gs_op)
                     VALUES ({landed}, 'bob', 1, 'c')"
            );
            ctx.postgres.execute(&row).await.expect("Failed to land");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    tokio::select! {
        _ = ctx.run_pipeline_with_opts(&pipeline, opts()) => {}
        () = write => {}
    }

    let balances: Vec<(String, i64)> = ctx
        .postgres
        .query("SELECT account, balance FROM streamling.shared_balances ORDER BY account")
        .await
        .expect("Failed to query the balances");
    assert!(landed > 50, "{landed} rows landed");
    assert_eq!(balances[0], ("alice".to_string(), 1));
    assert!(
        // The last row may have landed after the run ended.
        (landed - 1..=landed).contains(&balances[1].1),
        "{landed} rows landed, {} counted",
        balances[1].1
    );
}
