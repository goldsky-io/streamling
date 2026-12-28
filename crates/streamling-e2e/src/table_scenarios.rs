//! The `table` transform's e2e scenarios, each run on the table backend it's
//! given. This repo runs them on `in_memory` (`tests/table.rs`); a table
//! backend plugin runs them on its own backend.

use crate::resources::KafkaResource;
use crate::{init_tracing, PipelineOpts, TestContext, TestContextOptions};
use serde::Serialize;
use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Indentation of a table's fields in the scenarios' pipelines.
const TABLE_FIELD_INDENT: &str = "    ";

/// App config settings, as env vars, for a test's pipelines.
pub type BackendEnv = fn(&TestContext) -> Vec<(String, String)>;

/// Queries on the test's Postgres that show that a backend, which drops every
/// row it commits from memory, had to read them back.
#[derive(Clone, Copy, Debug)]
pub struct Eviction {
    /// Counts the committed rows of a pipeline's only `table` transform.
    pub committed: &'static str,
    /// 1 once the running pipeline has read a row back.
    pub read_back: &'static str,
}

/// The backend a scenario's tables run on: the table fields that select it,
/// and for a plugin backend, its app config.
#[derive(Clone, Debug)]
pub struct TableBackend {
    fields: Vec<String>,
    /// Set for a plugin backend.
    plugin_env: Option<BackendEnv>,
    library: Option<PathBuf>,
    eviction: Option<Eviction>,
}

impl TableBackend {
    pub fn in_memory() -> Self {
        Self {
            fields: vec!["backend_type: in_memory".to_string()],
            plugin_env: None,
            library: None,
            eviction: None,
        }
    }

    /// A backend from the plugin library in `STREAMLING__PLUGIN__PATH`.
    /// `fields` are table fields, one per entry, such as
    /// `backend_type: my_backend`; `env` gives each test's pipelines the
    /// backend's settings.
    pub fn plugin(fields: &[&str], env: BackendEnv) -> Self {
        Self {
            fields: fields.iter().map(|field| field.to_string()).collect(),
            plugin_env: Some(env),
            library: None,
            eviction: None,
        }
    }

    /// The plugin library, instead of the one in `STREAMLING__PLUGIN__PATH`.
    pub fn library(mut self, path: PathBuf) -> Self {
        self.library = Some(path);
        self
    }

    /// The backend drops every row it commits from memory.
    pub fn evicting(mut self, eviction: Eviction) -> Self {
        self.eviction = Some(eviction);
        self
    }

    /// Between two parts of a scenario's input, so that the second one finds
    /// the table's `rows` rows dropped.
    async fn dropped(&self, ctx: &TestContext, rows: i64) {
        if let Some(Eviction { committed, .. }) = self.eviction {
            assert!(
                wait_for_count(ctx, committed, rows, LOAD_TIMEOUT).await,
                "the table didn't commit {rows} rows"
            );
        }
    }

    /// After the second part.
    async fn read_back(&self, ctx: &TestContext) {
        if let Some(Eviction { read_back, .. }) = self.eviction {
            assert!(
                wait_for_count(ctx, read_back, 1, LOAD_TIMEOUT).await,
                "the table read no row back"
            );
        }
    }

    /// A test context whose pipelines load the backend's plugin.
    pub async fn context(&self) -> TestContext {
        self.context_with(TestContextOptions::new()).await
    }

    async fn context_with(&self, mut options: TestContextOptions) -> TestContext {
        if self.plugin_env.is_some() {
            options = options.with_plugin();
        }
        TestContext::with_options(options)
            .await
            .expect("Failed to create test context")
    }

    /// Options for a pipeline of `ctx`, with the backend's settings.
    pub fn pipeline_opts(&self, ctx: &TestContext) -> PipelineOpts {
        let mut env = self.plugin_env.map(|env| env(ctx)).unwrap_or_default();
        if let Some(library) = &self.library {
            let library = library.display().to_string();
            env.push(("STREAMLING__PLUGIN__PATH".to_string(), library));
        }
        env.into_iter()
            .fold(PipelineOpts::new(), |opts, (key, value)| {
                opts.env(key, value)
            })
    }

    /// The fields, as lines of a table in a pipeline.
    fn yaml_fields(&self) -> String {
        self.fields
            .iter()
            .map(|field| format!("{TABLE_FIELD_INDENT}{field}"))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[derive(Debug, Clone, Serialize)]
struct TestRecord {
    id: i64,
    value: String,
}

const TEST_SCHEMA: &str = r#"{
    "type": "record",
    "name": "TestRecord",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "value", "type": "string"}
    ]
}"#;

fn table_transform(backend: &TableBackend) -> String {
    let table_backend = backend.yaml_fields();
    format!(
        r#"
transforms:
  latest_values:
    type: table
{table_backend}
    primary_key: id
    sql: SELECT id, value FROM kafka_source
"#
    )
}

/// Runs a pipeline whose first input leaves `rows` rows in the table. It then
/// gets `rest`, and stops once `query` counts `expected`.
async fn run_in_two_parts(
    backend: &TableBackend,
    ctx: &TestContext,
    pipeline: &str,
    rows: i64,
    rest: impl Future<Output = ()>,
    (query, expected): (&str, i64),
) {
    let signal_when = async {
        backend.dropped(ctx, rows).await;
        rest.await;
        assert!(
            wait_for_count(ctx, query, expected, LOAD_TIMEOUT).await,
            "the output is incomplete"
        );
        backend.read_back(ctx).await;
    };
    let opts = backend
        .pipeline_opts(ctx)
        .env("STREAMLING__RECORD_BATCH_SIZE", "1");
    let (status, _) = ctx
        .run_pipeline_with_sigterm_when(pipeline, opts, signal_when, EXIT_DEADLINE)
        .await
        .expect("Streamling must exit after SIGTERM");
    assert!(status.success());
}

fn record(id: i64, value: &str) -> TestRecord {
    TestRecord {
        id,
        value: value.to_string(),
    }
}

fn kafka_source(topic: &str) -> String {
    format!(
        r#"
sources:
  kafka_source:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id
"#
    )
}

/// Upserts, repeated keys and deletes (one of them of a never-seen key)
/// leave the table's final state in a Postgres sink that reads the table.
pub async fn table_output_to_postgres(backend: &TableBackend) {
    let table_transform = table_transform(backend);
    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    const CHANGED: &str = "SELECT count(*) FILTER (WHERE value IN ('a2', 'c2')) \
         - count(*) FILTER (WHERE id = 2) FROM public.table_output";
    ctx.kafka
        .produce_avro_records(&[record(1, "a"), record(2, "b"), record(3, "c")])
        .await
        .expect("Failed to produce rows");
    let changes = async {
        ctx.kafka
            .produce_avro_records(&[record(1, "a2"), record(3, "c2")])
            .await
            .expect("Failed to produce upserts");
        ctx.kafka
            .produce_avro_records_with_op(&[record(2, ""), record(99, "")], "d")
            .await
            .expect("Failed to produce deletes");
    };

    let pipeline = format!(
        r#"{source}{table_transform}
sinks:
  pg_sink:
    type: postgres
    from: latest_values
    table: table_output
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        source = kafka_source(&ctx.kafka_topic),
    );

    run_in_two_parts(backend, &ctx, &pipeline, 3, changes, (CHANGED, 2)).await;

    let rows: Vec<(i64, String)> = ctx
        .postgres
        .query("SELECT id, value FROM public.table_output ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(rows, vec![(1, "a2".to_string()), (3, "c2".to_string())]);
}

/// A table nothing reads still acks checkpoints, so its source commits offsets.
pub async fn table_without_readers_commits_offsets(backend: &TableBackend) {
    let table_transform = table_transform(backend);
    const NUM_RECORDS: i64 = 10;
    const COMMIT_TIMEOUT: Duration = Duration::from_secs(60);
    const POLL_INTERVAL: Duration = Duration::from_millis(250);
    const EXIT_DEADLINE: Duration = Duration::from_secs(30);

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    let records: Vec<TestRecord> = (1..=NUM_RECORDS).map(|id| record(id, "v")).collect();
    ctx.kafka
        .produce_avro_records(&records)
        .await
        .expect("Failed to produce records");

    let pipeline = format!(
        "{}{table_transform}\nsinks: {{}}\n",
        kafka_source(&ctx.kafka_topic)
    );
    let group_id = format!("e2e-test-{}-kafka_source", ctx.test_id);
    let all_committed = async {
        let deadline = tokio::time::Instant::now() + COMMIT_TIMEOUT;
        while tokio::time::Instant::now() < deadline {
            if ctx.kafka.committed_offset(&group_id).await.ok().flatten() == Some(NUM_RECORDS) {
                return;
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    };

    let (status, _stderr) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            backend
                .pipeline_opts(&ctx)
                .env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "1"),
            all_committed,
            EXIT_DEADLINE,
        )
        .await
        .expect("Streamling must exit after SIGTERM");

    assert!(status.success());
    assert_eq!(
        ctx.kafka.committed_offset(&group_id).await.unwrap(),
        Some(NUM_RECORDS),
        "offsets must commit through the table's acks"
    );
}

#[derive(Debug, Clone, Serialize)]
struct Rate {
    address: String,
    amount: i64,
}

#[derive(Debug, Clone, Serialize)]
struct Transaction {
    id: i64,
    address: String,
}

const RATE_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Rate",
    "fields": [
        {"name": "address", "type": "string"},
        {"name": "amount", "type": "long"}
    ]
}"#;

const TRANSACTION_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Transaction",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "address", "type": "string"}
    ]
}"#;

const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Polls a `count(*)` query until it returns `expected`, or `timeout` passes.
async fn wait_for_count(ctx: &TestContext, query: &str, expected: i64, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if ctx.postgres.count(query).await.ok() == Some(expected) {
            return true;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    false
}

/// A SQL transform on another source enriches rows from the table's live
/// rows: the latest value per key, and NULL for a key the table lacks.
pub async fn lookup_eq_reads_the_table(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const LOAD_TIMEOUT: Duration = Duration::from_secs(60);
    const EXIT_DEADLINE: Duration = Duration::from_secs(30);
    const RATES_LOADED: &str = "SELECT count(*) FROM public.lookup_rates \
         WHERE (address, amount) IN (('0xa', 11), ('0xb', 20))";
    const ENRICHED: &str = "SELECT count(*) FROM public.lookup_enriched";

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(RATE_SCHEMA)
        .await
        .expect("Failed to register the rate schema");
    let transactions = ctx
        .create_kafka_topic("transactions")
        .await
        .expect("Failed to create the transactions topic");
    transactions
        .register_schema(TRANSACTION_SCHEMA)
        .await
        .expect("Failed to register the transaction schema");
    let rate = |address: &str, amount| Rate {
        address: address.to_string(),
        amount,
    };
    ctx.kafka
        .produce_avro_records(&[rate("0xa", 10), rate("0xb", 20), rate("0xa", 11)])
        .await
        .expect("Failed to produce rates");

    let pipeline = format!(
        r#"
sources:
  rates:
    type: kafka
    topic: {rates_topic}
    starting_offsets: earliest
    primary_key: address
  transactions:
    type: kafka
    topic: {transactions_topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  rates_mapping:
    type: table
{table_backend}
    primary_key: address
    sql: SELECT address, amount FROM rates
  enriched:
    type: sql
    primary_key: id
    sql: SELECT id, lookup_eq('rates_mapping', 'address', address, 'amount') AS calc_amount FROM transactions
sinks:
  rates_pg:
    type: postgres
    from: rates_mapping
    table: lookup_rates
    schema: public
    primary_key: address
    batch_size: 1
    batch_flush_interval: 100ms
  enriched_pg:
    type: postgres
    from: enriched
    table: lookup_enriched
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        rates_topic = ctx.kafka_topic,
        transactions_topic = transactions.topic,
    );

    // Rates reach Postgres only after the table applied them, so
    // transactions are produced once lookups are certain to hit.
    let signal_when = async {
        if !wait_for_count(&ctx, RATES_LOADED, 2, LOAD_TIMEOUT).await {
            return;
        }
        backend.dropped(&ctx, 2).await;
        let transaction = |id, address: &str| Transaction {
            id,
            address: address.to_string(),
        };
        transactions
            .produce_avro_records(&[
                transaction(1, "0xa"),
                transaction(2, "0xb"),
                transaction(3, "0xc"),
            ])
            .await
            .expect("Failed to produce transactions");
        wait_for_count(&ctx, ENRICHED, 3, LOAD_TIMEOUT).await;
        backend.read_back(&ctx).await;
    };

    let (status, _stderr) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            backend
                .pipeline_opts(&ctx)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
            signal_when,
            EXIT_DEADLINE,
        )
        .await
        .expect("Streamling must exit after SIGTERM");
    assert!(status.success());

    let rows: Vec<(i64, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, calc_amount FROM public.lookup_enriched ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(rows, vec![(1, Some(11)), (2, Some(20)), (3, None)]);
}

#[derive(Debug, Clone, Serialize)]
struct Balance {
    address: String,
    token: String,
    amount: i64,
}

#[derive(Debug, Clone, Serialize)]
struct Payment {
    id: i64,
    address: String,
    token: String,
}

/// `(id, amount, row_token, row_amount, found)` of an enriched payment.
type EnrichedPayment = (i64, Option<i64>, Option<String>, Option<i64>, bool);

const BALANCE_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Balance",
    "fields": [
        {"name": "address", "type": "string"},
        {"name": "token", "type": "string"},
        {"name": "amount", "type": "long"}
    ]
}"#;

const PAYMENT_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Payment",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "address", "type": "string"},
        {"name": "token", "type": "string"}
    ]
}"#;

/// `lookup_eq`, `lookup_row` and `lookup_exists` read a table with a
/// composite primary key: every key column must match.
pub async fn lookups_read_a_composite_key_table(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const LOAD_TIMEOUT: Duration = Duration::from_secs(60);
    const EXIT_DEADLINE: Duration = Duration::from_secs(30);
    const BALANCES_LOADED: &str = "SELECT count(*) FROM public.composite_balances \
         WHERE (address, token, amount) IN (('0xa', 'usdc', 11), ('0xa', 'weth', 20))";
    const ENRICHED: &str = "SELECT count(*) FROM public.composite_enriched";

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(BALANCE_SCHEMA)
        .await
        .expect("Failed to register the balance schema");
    let payments = ctx
        .create_kafka_topic("payments")
        .await
        .expect("Failed to create the payments topic");
    payments
        .register_schema(PAYMENT_SCHEMA)
        .await
        .expect("Failed to register the payment schema");
    let balance = |address: &str, token: &str, amount| Balance {
        address: address.to_string(),
        token: token.to_string(),
        amount,
    };
    ctx.kafka
        .produce_avro_records(&[
            balance("0xa", "usdc", 10),
            balance("0xa", "weth", 20),
            balance("0xa", "usdc", 11),
        ])
        .await
        .expect("Failed to produce balances");

    let pipeline = format!(
        r#"
sources:
  balances_src:
    type: kafka
    topic: {balances_topic}
    starting_offsets: earliest
    primary_key: address,token
  payments:
    type: kafka
    topic: {payments_topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  balances:
    type: table
{table_backend}
    primary_key: address,token
    sql: SELECT address, token, amount FROM balances_src
  enriched:
    type: sql
    primary_key: id
    sql: >-
      SELECT id,
        lookup_eq('balances', 'address, token', address, token, 'amount') AS amount,
        lookup_row('balances', 'address,token', address, token)['token'] AS row_token,
        lookup_row('balances', 'address,token', address, token)['amount'] AS row_amount,
        lookup_exists('balances', 'address,token', address, token) AS found
      FROM payments
sinks:
  balances_pg:
    type: postgres
    from: balances
    table: composite_balances
    schema: public
    primary_key: address,token
    batch_size: 1
    batch_flush_interval: 100ms
  enriched_pg:
    type: postgres
    from: enriched
    table: composite_enriched
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        balances_topic = ctx.kafka_topic,
        payments_topic = payments.topic,
    );

    // Balances reach Postgres only after the table applied them, so
    // payments are produced once lookups are certain to hit.
    let signal_when = async {
        if !wait_for_count(&ctx, BALANCES_LOADED, 2, LOAD_TIMEOUT).await {
            return;
        }
        backend.dropped(&ctx, 2).await;
        let payment = |id, address: &str, token: &str| Payment {
            id,
            address: address.to_string(),
            token: token.to_string(),
        };
        payments
            .produce_avro_records(&[
                payment(1, "0xa", "usdc"),
                payment(2, "0xa", "weth"),
                payment(3, "0xa", "dai"),
                payment(4, "0xb", "usdc"),
            ])
            .await
            .expect("Failed to produce payments");
        wait_for_count(&ctx, ENRICHED, 4, LOAD_TIMEOUT).await;
        backend.read_back(&ctx).await;
    };

    let (status, _stderr) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            backend
                .pipeline_opts(&ctx)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
            signal_when,
            EXIT_DEADLINE,
        )
        .await
        .expect("Streamling must exit after SIGTERM");
    assert!(status.success());

    let rows: Vec<EnrichedPayment> = ctx
        .postgres
        .query(
            "SELECT id, amount, row_token, row_amount, found \
             FROM public.composite_enriched ORDER BY id",
        )
        .await
        .expect("Failed to query");
    assert_eq!(
        rows,
        vec![
            (1, Some(11), Some("usdc".to_string()), Some(11), true),
            (2, Some(20), Some("weth".to_string()), Some(20), true),
            (3, None, None, None, false),
            (4, None, None, None, false),
        ]
    );
}

#[derive(Debug, Clone, Serialize)]
struct TimedRate {
    address: String,
    amount: i64,
    block_timestamp: i64,
}

const TIMED_RATE_SCHEMA: &str = r#"{
    "type": "record",
    "name": "TimedRate",
    "fields": [
        {"name": "address", "type": "string"},
        {"name": "amount", "type": "long"},
        {"name": "block_timestamp", "type": "long"}
    ]
}"#;

/// A windowed table garbage-collects the rows outside its window: a lookup
/// of one misses, and a lookup of a row inside the window hits. The table's
/// output still carries both rows.
pub async fn table_window_evicts_rows_outside_it(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const LOAD_TIMEOUT: Duration = Duration::from_secs(60);
    const EXIT_DEADLINE: Duration = Duration::from_secs(30);
    const GC_INTERVAL: &str = "500ms";
    /// A few of the table's GC intervals.
    const GC_WAIT: Duration = Duration::from_secs(3);
    const TWO_HOURS_SECS: i64 = 2 * 3600;
    const RATES_LOADED: &str = "SELECT count(*) FROM public.window_rates";
    const ENRICHED: &str = "SELECT count(*) FROM public.window_enriched";

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TIMED_RATE_SCHEMA)
        .await
        .expect("Failed to register the rate schema");
    let transactions = ctx
        .create_kafka_topic("transactions")
        .await
        .expect("Failed to create the transactions topic");
    transactions
        .register_schema(TRANSACTION_SCHEMA)
        .await
        .expect("Failed to register the transaction schema");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Clock before the Unix epoch")
        .as_secs() as i64;
    let rate = |address: &str, amount, block_timestamp| TimedRate {
        address: address.to_string(),
        amount,
        block_timestamp,
    };
    ctx.kafka
        .produce_avro_records(&[rate("0xa", 10, now - TWO_HOURS_SECS), rate("0xb", 20, now)])
        .await
        .expect("Failed to produce rates");

    let pipeline = format!(
        r#"
sources:
  rates:
    type: kafka
    topic: {rates_topic}
    starting_offsets: earliest
    primary_key: address
  transactions:
    type: kafka
    topic: {transactions_topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  rates_mapping:
    type: table
{table_backend}
    primary_key: address
    window: block_timestamp >= extract(epoch from now() - interval '1 hour')
    sql: SELECT address, amount, block_timestamp FROM rates
  enriched:
    type: sql
    primary_key: id
    sql: SELECT id, lookup_eq('rates_mapping', 'address', address, 'amount') AS calc_amount FROM transactions
sinks:
  rates_pg:
    type: postgres
    from: rates_mapping
    table: window_rates
    schema: public
    primary_key: address
    batch_size: 1
    batch_flush_interval: 100ms
  enriched_pg:
    type: postgres
    from: enriched
    table: window_enriched
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        rates_topic = ctx.kafka_topic,
        transactions_topic = transactions.topic,
    );

    // Rates reach Postgres only after the table applied them. The idle rates
    // source keeps delivering empty batches, which run the table's GC passes.
    let signal_when = async {
        if !wait_for_count(&ctx, RATES_LOADED, 2, LOAD_TIMEOUT).await {
            return;
        }
        tokio::time::sleep(GC_WAIT).await;
        backend.dropped(&ctx, 1).await;
        let transaction = |id, address: &str| Transaction {
            id,
            address: address.to_string(),
        };
        transactions
            .produce_avro_records(&[transaction(1, "0xa"), transaction(2, "0xb")])
            .await
            .expect("Failed to produce transactions");
        wait_for_count(&ctx, ENRICHED, 2, LOAD_TIMEOUT).await;
        backend.read_back(&ctx).await;
    };

    let (status, _stderr) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            backend
                .pipeline_opts(&ctx)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1")
                .env("STREAMLING__TABLE__WINDOW_GC_INTERVAL", GC_INTERVAL),
            signal_when,
            EXIT_DEADLINE,
        )
        .await
        .expect("Streamling must exit after SIGTERM");
    assert!(status.success());

    let rows: Vec<(i64, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, calc_amount FROM public.window_enriched ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(rows, vec![(1, None), (2, Some(20))]);
}

#[derive(Debug, Clone, Serialize)]
struct Transfer {
    id: i64,
    address: String,
    amount: i64,
    block_timestamp: i64,
}

const TRANSFER_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Transfer",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "address", "type": "string"},
        {"name": "amount", "type": "long"},
        {"name": "block_timestamp", "type": "long"}
    ]
}"#;

/// A `table_agg` over a windowed table aggregates its live rows: an upsert
/// replaces the key's previous amount, a delete and a window eviction drop
/// theirs, and a lookup of an address without rows misses.
pub async fn table_agg_sliding_window(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const LOAD_TIMEOUT: Duration = Duration::from_secs(60);
    const EXIT_DEADLINE: Duration = Duration::from_secs(30);
    const GC_INTERVAL: &str = "500ms";
    /// A few of the table's GC intervals.
    const GC_WAIT: Duration = Duration::from_secs(3);
    const TWO_HOURS_SECS: i64 = 2 * 3600;
    const UPSERTS_LOADED: &str = "SELECT count(*) FROM public.agg_transfers \
         WHERE (id, amount) IN ((1, 30), (2, 5), (3, 7))";
    const DELETED: &str = "SELECT count(*) FROM public.agg_transfers WHERE id = 4";
    const ENRICHED: &str = "SELECT count(*) FROM public.agg_enriched";

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register the transfer schema");
    let transactions = ctx
        .create_kafka_topic("transactions")
        .await
        .expect("Failed to create the transactions topic");
    transactions
        .register_schema(TRANSACTION_SCHEMA)
        .await
        .expect("Failed to register the transaction schema");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Clock before the Unix epoch")
        .as_secs() as i64;
    let transfer = |id, address: &str, amount, block_timestamp| Transfer {
        id,
        address: address.to_string(),
        amount,
        block_timestamp,
    };
    ctx.kafka
        .produce_avro_records(&[
            transfer(1, "0xa", 10, now),
            transfer(2, "0xa", 5, now - TWO_HOURS_SECS),
            transfer(3, "0xb", 7, now),
            transfer(4, "0xb", 100, now),
        ])
        .await
        .expect("Failed to produce transfers");

    let pipeline = format!(
        r#"
sources:
  transfers:
    type: kafka
    topic: {transfers_topic}
    starting_offsets: earliest
    primary_key: id
  transactions:
    type: kafka
    topic: {transactions_topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  transfer_window:
    type: table
{table_backend}
    primary_key: id
    window: block_timestamp >= extract(epoch from now() - interval '1 hour')
    sql: SELECT id, address, amount, block_timestamp FROM transfers
  volumes:
    type: table_agg
    sql: SELECT address, sum(amount) AS volume, count(*) AS transfers FROM transfer_window GROUP BY address
  enriched:
    type: sql
    primary_key: id
    sql: |
      SELECT
        id,
        lookup_eq('volumes', 'address', address, 'volume') AS volume,
        lookup_eq('volumes', 'address', address, 'transfers') AS transfers
      FROM transactions
sinks:
  transfers_pg:
    type: postgres
    from: transfer_window
    table: agg_transfers
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
  enriched_pg:
    type: postgres
    from: enriched
    table: agg_enriched
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        transfers_topic = ctx.kafka_topic,
        transactions_topic = transactions.topic,
    );

    // Transfers reach Postgres only after the table, and so the aggregate,
    // applied them. The idle transfers source keeps delivering empty batches,
    // which run the table's GC passes.
    let signal_when = async {
        // Transfer 2 is outside the window.
        backend.dropped(&ctx, 3).await;
        ctx.kafka
            .produce_avro_records(&[transfer(1, "0xa", 30, now)])
            .await
            .expect("Failed to produce the upsert");
        ctx.kafka
            .produce_avro_records_with_op(&[transfer(4, "0xb", 100, now)], "d")
            .await
            .expect("Failed to produce the delete");
        if !wait_for_count(&ctx, UPSERTS_LOADED, 3, LOAD_TIMEOUT).await
            || !wait_for_count(&ctx, DELETED, 0, LOAD_TIMEOUT).await
        {
            return;
        }
        tokio::time::sleep(GC_WAIT).await;
        let transaction = |id, address: &str| Transaction {
            id,
            address: address.to_string(),
        };
        transactions
            .produce_avro_records(&[
                transaction(1, "0xa"),
                transaction(2, "0xb"),
                transaction(3, "0xc"),
            ])
            .await
            .expect("Failed to produce transactions");
        wait_for_count(&ctx, ENRICHED, 3, LOAD_TIMEOUT).await;
        backend.read_back(&ctx).await;
    };

    let (status, _stderr) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            backend
                .pipeline_opts(&ctx)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1")
                .env("STREAMLING__TABLE__WINDOW_GC_INTERVAL", GC_INTERVAL),
            signal_when,
            EXIT_DEADLINE,
        )
        .await
        .expect("Streamling must exit after SIGTERM");
    assert!(status.success());

    let rows: Vec<(i64, Option<i64>, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, volume, transfers FROM public.agg_enriched ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(
        rows,
        vec![
            (1, Some(30), Some(1)),
            (2, Some(7), Some(1)),
            (3, None, None)
        ]
    );
}

/// Replaying month-old transfers through a `watermark()` window keeps the
/// hour before the latest transfer; a `now()` window would evict them all.
/// Each lookup reads the table as of its own transfer, so the replay gives
/// exactly the results it gave live. The late transfer is evicted in its own
/// apply, so no lookup sees it.
pub async fn table_watermark_window_backfill(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const MONTH_SECS: i64 = 30 * 24 * 3600;
    const MINUTE_SECS: i64 = 60;
    const LATE_AMOUNT: i64 = 100;

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register the transfer schema");
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Clock before the Unix epoch")
        .as_secs() as i64
        - MONTH_SECS;
    let transfer = |id, minutes: i64, amount| Transfer {
        id,
        address: "0xa".to_string(),
        amount,
        block_timestamp: start + minutes * MINUTE_SECS,
    };
    let transfers = [
        transfer(1, 0, 1),
        transfer(2, 30, 1),
        transfer(3, 50, 1),
        transfer(4, 120, 1),
        transfer(5, 10, LATE_AMOUNT),
        transfer(6, 125, 1),
    ];
    let (first_hour, later) = transfers.split_at(3);
    let produce = async |transfers: &[Transfer]| {
        ctx.kafka
            .produce_avro_records(transfers)
            .await
            .expect("Failed to produce transfers");
    };
    produce(first_hour).await;

    let pipeline = format!(
        r#"
sources:
  transfers:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  transfer_window:
    type: table
{table_backend}
    primary_key: id
    window: block_timestamp >= watermark(block_timestamp) - 3600
    sql: SELECT id, address, amount, block_timestamp FROM transfers
  hour_counts:
    type: table_agg
    sql: SELECT address, count(*) AS transfers, sum(amount) AS volume FROM transfer_window GROUP BY address
  enriched:
    type: sql
    primary_key: id
    sql: |
      SELECT
        id,
        lookup_eq('hour_counts', 'address', address, 'transfers') AS hour_transfers,
        lookup_eq('hour_counts', 'address', address, 'volume') AS hour_volume
      FROM transfers
sinks:
  enriched_pg:
    type: postgres
    from: enriched
    table: backfill_enriched
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
    );

    let output = "SELECT count(*) FROM public.backfill_enriched";
    let output = (output, transfers.len() as i64);
    run_in_two_parts(backend, &ctx, &pipeline, 3, produce(later), output).await;

    let rows: Vec<(i64, Option<i64>, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, hour_transfers, hour_volume FROM public.backfill_enriched ORDER BY id")
        .await
        .expect("Failed to query");
    // Every transfer has amount 1 except the late one, so each hour's volume
    // is its count.
    let expected: Vec<(i64, Option<i64>, Option<i64>)> =
        [(1, 1), (2, 2), (3, 3), (4, 1), (5, 1), (6, 2)]
            .into_iter()
            .map(|(id, transfers)| (id, Some(transfers), Some(transfers)))
            .collect();
    assert_eq!(rows, expected);
}

/// Two readers of the same table, each behind its own buffered channel, see
/// exact per-transfer results: a count over the last hour, and the transfer
/// right at the hour's edge, which any later transfer evicts.
pub async fn table_read_by_two_consumers_at_once(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const MONTH_SECS: i64 = 30 * 24 * 3600;
    const MINUTE_SECS: i64 = 60;
    const NUM_TRANSFERS: i64 = 100;
    const MINUTES_APART: i64 = 10;
    /// Transfers within the hour, the latest included.
    const IN_WINDOW: i64 = 60 / MINUTES_APART + 1;

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register the transfer schema");
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Clock before the Unix epoch")
        .as_secs() as i64
        - MONTH_SECS;
    let transfers: Vec<Transfer> = (1..=NUM_TRANSFERS)
        .map(|id| Transfer {
            id,
            address: "0xa".to_string(),
            amount: 1,
            block_timestamp: start + id * MINUTES_APART * MINUTE_SECS,
        })
        .collect();
    let (first_half, second_half) = transfers.split_at(transfers.len() / 2);
    let produce = async |transfers: &[Transfer]| {
        ctx.kafka
            .produce_avro_records(transfers)
            .await
            .expect("Failed to produce transfers");
    };
    produce(first_half).await;

    let pipeline = format!(
        r#"
sources:
  transfers:
    type: kafka
    topic: {topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  transfer_window:
    type: table
{table_backend}
    primary_key: id
    window: block_timestamp >= watermark(block_timestamp) - 3600
    sql: SELECT id, address, amount, block_timestamp FROM transfers
  hour_counts:
    type: table_agg
    sql: SELECT address, count(*) AS transfers FROM transfer_window GROUP BY address
  counted:
    type: sql
    primary_key: id
    sql: SELECT id, lookup_eq('hour_counts', 'address', address, 'transfers') AS hour_transfers FROM transfers
  edge:
    type: sql
    primary_key: id
    sql: SELECT id, lookup_eq('transfer_window', 'id', id - {edge_offset}, 'amount') AS edge_amount FROM transfers
sinks:
  counted_pg:
    type: postgres
    from: counted
    table: two_readers_counted
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
  edge_pg:
    type: postgres
    from: edge
    table: two_readers_edge
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        topic = ctx.kafka_topic,
        edge_offset = IN_WINDOW - 1,
    );

    const OUTPUT: &str = "SELECT (SELECT count(*) FROM public.two_readers_counted) \
         + (SELECT count(*) FROM public.two_readers_edge)";
    let output = (OUTPUT, 2 * NUM_TRANSFERS);
    let rest = produce(second_half);
    run_in_two_parts(backend, &ctx, &pipeline, IN_WINDOW, rest, output).await;

    let counted: Vec<(i64, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, hour_transfers FROM public.two_readers_counted ORDER BY id")
        .await
        .expect("Failed to query");
    let expected_counted: Vec<(i64, Option<i64>)> = (1..=NUM_TRANSFERS)
        .map(|id| (id, Some(id.min(IN_WINDOW))))
        .collect();
    assert_eq!(counted, expected_counted);

    let edge: Vec<(i64, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, edge_amount FROM public.two_readers_edge ORDER BY id")
        .await
        .expect("Failed to query");
    let expected_edge: Vec<(i64, Option<i64>)> = (1..=NUM_TRANSFERS)
        .map(|id| (id, (id >= IN_WINDOW).then_some(1)))
        .collect();
    assert_eq!(edge, expected_edge);
}

const SINGLE_PARTITION: i32 = 1;
const SELF_JOIN_PARTITIONS: i32 = 2;

/// A lookup into a table built from the reader's own source sees the reader's
/// row: the table applies each batch before the source hands it to the reader.
/// One row per batch, so a stale or missed lookup shows up in the final state.
/// Records are keyed by id, so all versions of a key share a Kafka partition.
async fn assert_self_join_never_misses(
    backend: &TableBackend,
    ctx: &TestContext,
    topic: &KafkaResource,
    parallelism: i32,
) {
    let table_transform = table_transform(backend);
    const NUM_IDS: i64 = 200;
    const NUM_UPDATED: i64 = 50;
    const MISMATCHES: &str =
        "SELECT count(*) FROM public.self_join WHERE looked_up IS DISTINCT FROM value";
    let wrong_final_values = format!(
        "SELECT count(*) FROM public.self_join_table WHERE value <> \
         CASE WHEN id <= {NUM_UPDATED} THEN 'u' || id ELSE 'v' || id END"
    );

    topic
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    let produce = async |ids: i64, value: &str| {
        let records: Vec<TestRecord> = (1..=ids)
            .map(|id| record(id, &format!("{value}{id}")))
            .collect();
        topic
            .produce_avro_records_keyed(&records, |record| record.id.to_string())
            .await
            .expect("Failed to produce records");
    };
    produce(NUM_IDS, "v").await;

    let pipeline = format!(
        r#"{source}    parallelism: {parallelism}{table_transform}  joined:
    type: sql
    primary_key: id
    sql: SELECT id, value, lookup_eq('latest_values', 'id', id, 'value') AS looked_up FROM kafka_source
sinks:
  pg_sink:
    type: postgres
    from: joined
    table: self_join
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
  table_sink:
    type: postgres
    from: latest_values
    table: self_join_table
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        source = kafka_source(&topic.topic),
    );

    const UPDATED: &str = "SELECT (SELECT count(*) FROM public.self_join WHERE value LIKE 'u%') \
         + (SELECT count(*) FROM public.self_join_table WHERE value LIKE 'u%')";
    let output = (UPDATED, 2 * NUM_UPDATED);
    let updates = produce(NUM_UPDATED, "u");
    run_in_two_parts(backend, ctx, &pipeline, NUM_IDS, updates, output).await;

    assert_eq!(
        ctx.postgres
            .count("SELECT count(*) FROM public.self_join")
            .await
            .expect("Failed to count rows"),
        NUM_IDS
    );
    assert_eq!(
        ctx.postgres
            .count(MISMATCHES)
            .await
            .expect("Failed to count mismatches"),
        0,
        "every lookup must see the row being processed"
    );
    assert_eq!(
        ctx.postgres
            .count("SELECT count(*) FROM public.self_join_table")
            .await
            .expect("Failed to count table rows"),
        NUM_IDS
    );
    assert_eq!(
        ctx.postgres
            .count(&wrong_final_values)
            .await
            .expect("Failed to count wrong final values"),
        0,
        "the table's output must end with every key's last value"
    );
}

pub async fn lookup_eq_self_join_never_misses(backend: &TableBackend) {
    init_tracing();
    let ctx = backend.context().await;
    assert_self_join_never_misses(backend, &ctx, &ctx.kafka, SINGLE_PARTITION).await;
}

/// Each source partition applies its own batches, so the guarantee holds in
/// every partition.
pub async fn lookup_eq_self_join_never_misses_across_partitions(backend: &TableBackend) {
    init_tracing();
    let ctx = backend.context().await;
    let topic = ctx
        .create_kafka_topic_with_partitions("self_join", SELF_JOIN_PARTITIONS)
        .await
        .expect("Failed to create multi-partition topic");
    assert_self_join_never_misses(backend, &ctx, &topic, SELF_JOIN_PARTITIONS).await;
}

/// A smoke test of a `table_agg` over a windowed table read from two
/// partitions, whose groups get rows from both: each lookup counts its own
/// row, and once the input is idle a lookup from another source reads exact
/// totals. Cross-partition consistency, the aggregate equal to its SQL over
/// the table at the reader's moment, is proven by the `aggregate.rs` unit test
/// `the_aggregate_and_its_table_agree_after_every_batch_across_partitions`.
/// Records are keyed by id, so all versions of a transfer share a partition;
/// some move to another address.
pub async fn table_agg_across_partitions(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    const PARTITIONS: i32 = 2;
    const NUM_IDS: i64 = 200;
    const NUM_MOVED: i64 = 50;
    const MOVED_AMOUNT_OFFSET: i64 = 1000;
    const ADDRESSES: [&str; 4] = ["0xa", "0xb", "0xc", "0xd"];
    const MONTH_SECS: i64 = 30 * 24 * 3600;
    const LOAD_TIMEOUT: Duration = Duration::from_secs(120);
    const EXIT_DEADLINE: Duration = Duration::from_secs(30);
    const ENRICHED: &str = "SELECT count(*) FROM public.xp_enriched";
    const TOTALS: &str = "SELECT count(*) FROM public.xp_totals";
    const MISSED_OWN_ROW: &str = "SELECT count(*) FROM public.xp_enriched \
         WHERE looked_up_amount IS DISTINCT FROM amount \
         OR transfers IS NULL OR transfers < 1 OR volume IS NULL OR volume < amount";

    init_tracing();
    let ctx = backend.context().await;
    let transfers_topic = ctx
        .create_kafka_topic_with_partitions("xp_transfers", PARTITIONS)
        .await
        .expect("Failed to create the transfers topic");
    transfers_topic
        .register_schema(TRANSFER_SCHEMA)
        .await
        .expect("Failed to register the transfer schema");
    let queries = ctx
        .create_kafka_topic("xp_queries")
        .await
        .expect("Failed to create the queries topic");
    queries
        .register_schema(TRANSACTION_SCHEMA)
        .await
        .expect("Failed to register the query schema");

    // A month old, within one hour, so the backfill evicts nothing.
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Clock before the Unix epoch")
        .as_secs() as i64
        - MONTH_SECS;
    let address = |index: i64| ADDRESSES[index as usize % ADDRESSES.len()].to_string();
    let transfers: Vec<Transfer> = (1..=NUM_IDS)
        .map(|id| Transfer {
            id,
            address: address(id),
            amount: id,
            block_timestamp: start + id,
        })
        .chain((1..=NUM_MOVED).map(|id| Transfer {
            id,
            address: address(id + 1),
            amount: MOVED_AMOUNT_OFFSET + id,
            block_timestamp: start + NUM_IDS + id,
        }))
        .collect();
    let (first, moved) = transfers.split_at(NUM_IDS as usize);
    let produce = async |transfers: &[Transfer]| {
        transfers_topic
            .produce_avro_records_keyed(transfers, |transfer| transfer.id.to_string())
            .await
            .expect("Failed to produce transfers");
    };
    produce(first).await;

    let pipeline = format!(
        r#"
sources:
  transfers:
    type: kafka
    topic: {transfers_topic}
    starting_offsets: earliest
    primary_key: id
    parallelism: {PARTITIONS}
  queries:
    type: kafka
    topic: {queries_topic}
    starting_offsets: earliest
    primary_key: id
transforms:
  transfer_window:
    type: table
{table_backend}
    primary_key: id
    window: block_timestamp >= watermark(block_timestamp) - 3600
    sql: SELECT id, address, amount, block_timestamp FROM transfers
  volumes:
    type: table_agg
    sql: SELECT address, sum(amount) AS volume, count(*) AS transfers FROM transfer_window GROUP BY address
  enriched:
    type: sql
    primary_key: block_timestamp
    sql: |
      SELECT
        block_timestamp,
        amount,
        lookup_eq('transfer_window', 'id', id, 'amount') AS looked_up_amount,
        lookup_eq('volumes', 'address', address, 'transfers') AS transfers,
        lookup_eq('volumes', 'address', address, 'volume') AS volume
      FROM transfers
  totals:
    type: sql
    primary_key: id
    sql: |
      SELECT
        id,
        lookup_eq('volumes', 'address', address, 'volume') AS volume,
        lookup_eq('volumes', 'address', address, 'transfers') AS transfers
      FROM queries
sinks:
  enriched_pg:
    type: postgres
    from: enriched
    table: xp_enriched
    schema: public
    primary_key: block_timestamp
    batch_size: 1
    batch_flush_interval: 100ms
  totals_pg:
    type: postgres
    from: totals
    table: xp_totals
    schema: public
    primary_key: id
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        transfers_topic = transfers_topic.topic,
        queries_topic = queries.topic,
    );

    // A transfer reaches Postgres only after the table, and so the
    // aggregate, applied it.
    let signal_when = async {
        backend.dropped(&ctx, NUM_IDS).await;
        produce(moved).await;
        if !wait_for_count(&ctx, ENRICHED, transfers.len() as i64, LOAD_TIMEOUT).await {
            return;
        }
        let questions: Vec<Transaction> = (1..)
            .zip(ADDRESSES)
            .map(|(id, address)| Transaction {
                id,
                address: address.to_string(),
            })
            .collect();
        queries
            .produce_avro_records(&questions)
            .await
            .expect("Failed to produce queries");
        wait_for_count(&ctx, TOTALS, ADDRESSES.len() as i64, LOAD_TIMEOUT).await;
        backend.read_back(&ctx).await;
    };

    let (status, _stderr) = ctx
        .run_pipeline_with_sigterm_when(
            &pipeline,
            backend
                .pipeline_opts(&ctx)
                .env("STREAMLING__RECORD_BATCH_SIZE", "1"),
            signal_when,
            EXIT_DEADLINE,
        )
        .await
        .expect("Streamling must exit after SIGTERM");
    assert!(status.success());

    assert_eq!(
        ctx.postgres
            .count(ENRICHED)
            .await
            .expect("Failed to count lookups"),
        transfers.len() as i64
    );
    assert_eq!(
        ctx.postgres
            .count(MISSED_OWN_ROW)
            .await
            .expect("Failed to count lookups that missed their own row"),
        0,
        "every lookup must count the row being processed"
    );

    let mut latest: std::collections::BTreeMap<i64, &Transfer> = Default::default();
    for transfer in &transfers {
        latest.insert(transfer.id, transfer);
    }
    let expected: Vec<(i64, Option<i64>, Option<i64>)> = (1..)
        .zip(ADDRESSES)
        .map(|(id, address)| {
            let rows: Vec<&&Transfer> = latest
                .values()
                .filter(|transfer| transfer.address == address)
                .collect();
            (
                id,
                Some(rows.iter().map(|transfer| transfer.amount).sum()),
                Some(rows.len() as i64),
            )
        })
        .collect();
    let totals: Vec<(i64, Option<i64>, Option<i64>)> = ctx
        .postgres
        .query("SELECT id, volume, transfers FROM public.xp_totals ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(totals, expected);
}

/// A table reading a SQL transform is applied inside that transform's node.
pub async fn table_reads_a_sql_transform(backend: &TableBackend) {
    let table_backend = backend.yaml_fields();
    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");

    let produce = async |records: &[TestRecord]| {
        ctx.kafka
            .produce_avro_records(records)
            .await
            .expect("Failed to produce records");
    };
    produce(&[record(1, "a"), record(2, "b")]).await;

    let pipeline = format!(
        r#"{source}
transforms:
  clean:
    type: sql
    primary_key: id
    sql: SELECT id, value FROM kafka_source
  latest_values:
    type: table
{table_backend}
    primary_key: id
    sql: SELECT id, value FROM clean
sinks:
  pg_sink:
    type: postgres
    from: latest_values
    table: table_over_transform
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        source = kafka_source(&ctx.kafka_topic),
    );

    const UPDATED: &str = "SELECT count(*) FROM public.table_over_transform WHERE value = 'a2'";
    let update = [record(1, "a2")];
    run_in_two_parts(backend, &ctx, &pipeline, 2, produce(&update), (UPDATED, 1)).await;

    let rows: Vec<(i64, String)> = ctx
        .postgres
        .query("SELECT id, value FROM public.table_over_transform ORDER BY id")
        .await
        .expect("Failed to query");
    assert_eq!(rows, vec![(1, "a2".to_string()), (2, "b".to_string())]);
}

/// A table over a filtered source holds only the rows the filter keeps, and is
/// still applied before the source hands a batch to its other readers.
pub async fn table_over_a_filtered_source(backend: &TableBackend) {
    let table_transform = table_transform(backend);
    const NUM_IDS: i64 = 20;
    const KEPT_IDS: i64 = NUM_IDS / 2;
    const NUM_UPDATED: i64 = 4;
    const MISMATCHES: &str =
        "SELECT count(*) FROM public.filtered_join WHERE looked_up IS DISTINCT FROM value";

    init_tracing();
    let ctx = backend.context().await;
    ctx.kafka
        .register_schema(TEST_SCHEMA)
        .await
        .expect("Failed to register schema");
    let produce = async |ids: i64, value: &str| {
        let records: Vec<TestRecord> = (1..=ids)
            .map(|id| record(id, &format!("{value}{id}")))
            .collect();
        ctx.kafka
            .produce_avro_records(&records)
            .await
            .expect("Failed to produce records");
    };
    produce(NUM_IDS, "v").await;

    let pipeline = format!(
        r#"{source}    filter: "id % 2 = 0"{table_transform}  joined:
    type: sql
    primary_key: id
    sql: SELECT id, value, lookup_eq('latest_values', 'id', id, 'value') AS looked_up FROM kafka_source
sinks:
  pg_sink:
    type: postgres
    from: joined
    table: filtered_join
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
  table_sink:
    type: postgres
    from: latest_values
    table: filtered_table
    schema: public
    primary_key: id
    on_conflict: update
    batch_size: 1
    batch_flush_interval: 100ms
"#,
        source = kafka_source(&ctx.kafka_topic),
    );

    const UPDATED: &str =
        "SELECT (SELECT count(*) FROM public.filtered_join WHERE value LIKE 'u%') \
         + (SELECT count(*) FROM public.filtered_table WHERE value LIKE 'u%')";
    let updates = produce(NUM_UPDATED, "u");
    run_in_two_parts(
        backend,
        &ctx,
        &pipeline,
        KEPT_IDS,
        updates,
        (UPDATED, NUM_UPDATED),
    )
    .await;

    let rows: Vec<(i64, String)> = ctx
        .postgres
        .query("SELECT id, value FROM public.filtered_table ORDER BY id")
        .await
        .expect("Failed to query");
    let kept: Vec<(i64, String)> = (1..=NUM_IDS)
        .filter(|id| id % 2 == 0)
        .map(|id| match id {
            ..=NUM_UPDATED => (id, format!("u{id}")),
            _ => (id, format!("v{id}")),
        })
        .collect();
    assert_eq!(
        rows, kept,
        "the table must hold only the rows the filter keeps"
    );
    assert_eq!(
        ctx.postgres
            .count("SELECT count(*) FROM public.filtered_join")
            .await
            .expect("Failed to count rows"),
        KEPT_IDS
    );
    assert_eq!(
        ctx.postgres
            .count(MISMATCHES)
            .await
            .expect("Failed to count mismatches"),
        0,
        "every lookup must see the row being processed"
    );
}

#[derive(Debug, Clone, Serialize)]
struct Amount {
    seq: i64,
    id: i64,
    k: i64,
    num: i64,
}

const AMOUNT_SCHEMA: &str = r#"{
    "type": "record",
    "name": "Amount",
    "fields": [
        {"name": "seq", "type": "long"},
        {"name": "id", "type": "long"},
        {"name": "k", "type": "long"},
        {"name": "num", "type": "long"}
    ]
}"#;

/// Later rows replace earlier ones of the same `id`, so a row that is applied
/// twice or out of order changes the totals of its group `k`.
fn amount(seq: i64) -> Amount {
    let id = seq * 7 % 80;
    Amount {
        seq,
        id,
        k: id % 5,
        num: seq * seq % 101,
    }
}

/// How long the restart scenarios wait for rows, or for a crash.
const LOAD_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_DEADLINE: Duration = Duration::from_secs(30);

const ROWS_AT_ONCE: i64 = 10;
const ROWS_AFTER_THE_STOP: i64 = 100;

/// A pipeline that sends each row of `amounts`, a source in YAML, with the total
/// of its group.
fn running_totals(backend: &TableBackend, amounts: &str) -> String {
    format!(
        r#"
sources:
  amounts:
    primary_key: seq
{amounts}
transforms:
  latest:
    type: table
{table_backend}
    primary_key: id
    sql: SELECT seq, id, k, num FROM amounts
  totals:
    type: table_agg
    sql: SELECT k, sum(num) AS total FROM latest GROUP BY k
  running:
    type: sql
    primary_key: seq
    sql: SELECT seq, lookup_eq('totals', 'k', k, 'total') AS total FROM latest
sinks:
  out:
    type: postgres
    from: running
    table: running_totals
    schema: public
    primary_key: seq
    on_conflict: update
    batch_flush_interval: 100ms
"#,
        table_backend = backend.yaml_fields(),
    )
}

/// Options that let a second run continue the first one of `ctx`.
fn restart_opts(backend: &TableBackend, ctx: &TestContext) -> PipelineOpts {
    let state = ctx.temp_dir.path().join("state.db");
    backend
        .pipeline_opts(ctx)
        .timeout(LOAD_TIMEOUT)
        .env("STREAMLING__APPLICATION_ID", &ctx.test_id)
        .env("STREAMLING__STATE_BACKEND__BACKEND_TYPE", "Sqlite")
        .env(
            "STREAMLING__STATE_BACKEND__SQLITE__DATABASE_PATH",
            state.display().to_string(),
        )
        .env("STREAMLING__CHECKPOINT_INTERVAL_SEC", "1")
        // Rows of one batch see each other's totals.
        .env("STREAMLING__RECORD_BATCH_SIZE", "1")
}

/// Runs `pipeline` until `crash`, a setting that makes the table backend kill
/// the process.
async fn run_until_crash(
    ctx: &TestContext,
    pipeline: &str,
    opts: PipelineOpts,
    (key, value): (&str, &str),
) {
    let run = ctx.run_pipeline_with_opts(pipeline, opts.env(key, value));
    let run = run.await.map_err(|e| e.to_string());
    // A signal ended the process, so it has no exit code.
    assert!(
        run.as_ref().is_err_and(|e| e.ends_with("status: None")),
        "the first run must crash: {run:?}"
    );
}

async fn wait_for_totals(ctx: &TestContext, rows: i64) {
    let query = format!("SELECT least(count(*), {rows}) FROM public.running_totals");
    assert!(
        wait_for_count(ctx, &query, rows, LOAD_TIMEOUT).await,
        "{rows} rows didn't reach the sink"
    );
}

/// Asserts that the sink has every total that an uninterrupted run over the
/// first `rows` rows sends.
async fn assert_uninterrupted_totals(ctx: &TestContext, rows: i64) {
    let mut nums = HashMap::new();
    let expected = (0..rows).map(amount).map(|Amount { seq, id, k, num }| {
        nums.insert(id, (k, num));
        let group = nums.values().filter(|(group, _)| *group == k);
        (seq, group.map(|(_, num)| num).sum::<i64>())
    });
    let query = "SELECT seq::text, total::text FROM public.running_totals r ORDER BY r.seq";
    let totals = ctx.postgres.query_rows_as_text(query).await;
    let totals: Vec<(i64, i64)> = totals
        .expect("Failed to read the totals")
        .iter()
        .map(|row| (row[0].parse().unwrap(), row[1].parse().unwrap()))
        .collect();
    assert_eq!(totals.len() as i64, rows);
    let wrong = expected
        .zip(totals)
        .filter(|(expected, total)| expected != total);
    let wrong: Vec<_> = wrong.collect();
    assert!(wrong.is_empty(), "(expected, got): {wrong:?}");
}

/// Stops a pipeline in the middle of its input and restarts it. Every row must
/// get the total that it has in an uninterrupted run. Needs a durable backend.
///
/// `crash` is a setting that makes the backend kill the first run's process;
/// without one the run gets a SIGTERM.
///
/// Each partition of the topic has a consumer of its own, and the one that gets
/// a checkpoint's marker first waits for the other at the table. In a consumer
/// group the other would get its partition only while the first one polls.
pub async fn a_restart_repeats_the_uninterrupted_run(
    backend: &TableBackend,
    crash: Option<(&str, &str)>,
) {
    const PARTITIONS: i32 = 2;
    /// Some checkpoints fit in between, at one per second.
    const ROWS_BEFORE_SIGTERM: i64 = 500;

    init_tracing();
    let ctx = backend.context().await;
    let topic = ctx
        .create_kafka_topic_with_partitions("amounts", PARTITIONS)
        .await
        .expect("Failed to create the topic");
    topic
        .register_schema(AMOUNT_SCHEMA)
        .await
        .expect("Failed to register the schema");
    let source = format!(
        "    type: kafka
    topic: {}
    starting_offsets: earliest
    parallelism: {PARTITIONS}",
        topic.topic
    );
    let pipeline = running_totals(backend, &source);
    let opts = restart_opts(backend, &ctx);

    let first_run = async {
        if let Some(crash) = crash {
            run_until_crash(&ctx, &pipeline, opts.clone(), crash).await;
        } else {
            let enough = wait_for_totals(&ctx, ROWS_BEFORE_SIGTERM);
            let (status, _) = ctx
                .run_pipeline_with_sigterm_when(&pipeline, opts.clone(), enough, EXIT_DEADLINE)
                .await
                .expect("The first run failed");
            assert!(status.success());
        }
    };
    let rows = produce_amounts_past(&topic, 0, first_run).await;
    let all = wait_for_totals(&ctx, rows);
    let (status, _) = ctx
        .run_pipeline_with_sigterm_when(&pipeline, opts, all, EXIT_DEADLINE)
        .await
        .expect("The second run failed");
    assert!(status.success());
    assert_uninterrupted_totals(&ctx, rows).await;
}

/// The rows of one group stay in order, in one partition.
async fn produce_amounts(topic: &KafkaResource, rows: std::ops::Range<i64>) {
    let rows: Vec<Amount> = rows.map(amount).collect();
    topic
        .produce_avro_records_keyed(&rows, |row| row.k.to_string())
        .await
        .expect("Failed to produce records");
}

/// Produces rows, from row `rows` on, until `stop` is done, and some more for a
/// second run. So no machine is too fast to be stopped in the middle of its
/// input. Returns how many rows there are.
async fn produce_amounts_past(
    topic: &KafkaResource,
    mut rows: i64,
    stop: impl Future<Output = ()>,
) -> i64 {
    let stopped = AtomicBool::new(false);
    let produce = async {
        while !stopped.load(Ordering::SeqCst) {
            produce_amounts(topic, rows..rows + ROWS_AT_ONCE).await;
            rows += ROWS_AT_ONCE;
        }
    };
    let stop = async {
        stop.await;
        stopped.store(true, Ordering::SeqCst);
    };
    tokio::join!(produce, stop);
    produce_amounts(topic, rows..rows + ROWS_AFTER_THE_STOP).await;
    rows + ROWS_AFTER_THE_STOP
}

/// What the first run of [`a_restart_over_clickhouse_repeats_the_uninterrupted_run`]
/// reads when it crashes.
#[derive(Clone, Copy, PartialEq)]
pub enum CrashIn {
    ClickHouse,
    /// ClickHouse, before a hybrid source goes on with Kafka.
    Backfill,
    /// Kafka, after a hybrid source has read ClickHouse.
    Live,
}

/// Like [`a_restart_repeats_the_uninterrupted_run`], with the first rows in
/// ClickHouse. The next ones, if any, are in Kafka, and a hybrid source reads
/// both.
pub async fn a_restart_over_clickhouse_repeats_the_uninterrupted_run(
    backend: &TableBackend,
    crash: (&str, &str),
    crash_in: CrashIn,
) {
    init_tracing();
    // At a query per row the first run reads the many for longer than it takes
    // to crash, on any machine.
    let (archived, page_size) = if crash_in == CrashIn::Live {
        (100, "50")
    } else {
        (2000, "1")
    };
    let options = TestContextOptions::new().with_clickhouse();
    let ctx = backend.context_with(options).await;
    let clickhouse = ctx.clickhouse.as_ref().expect("no ClickHouse");
    let archive = format!(
        "CREATE TABLE amounts ENGINE = MergeTree ORDER BY seq AS
         SELECT toInt64(number) AS seq, seq * 7 % 80 AS id, id % 5 AS k, seq * seq % 101 AS num
         FROM numbers({archived})"
    );
    let offsets = "CREATE TABLE kafka_offsets (topic String, partition Int32, offset UInt32)
                   ENGINE = MergeTree ORDER BY (topic, partition)";
    for table in [archive.as_str(), offsets] {
        clickhouse
            .execute(table)
            .await
            .expect("no ClickHouse table");
    }
    ctx.kafka
        .register_schema(AMOUNT_SCHEMA)
        .await
        .expect("Failed to register the schema");

    let source = if crash_in == CrashIn::ClickHouse {
        "    type: clickhouse\n    table_name: amounts".to_string()
    } else {
        format!(
            "    type: hybrid
    bounded_sources: [{{ source_type: clickhouse, table_name: amounts }}]
    unbounded_source: {{ source_type: kafka, topic: {topic}, start_at: earliest }}
    offset_table: {{ topic_name: {topic}, table_name: kafka_offsets }}",
            topic = ctx.kafka_topic
        )
    };
    let pipeline = running_totals(backend, &source);
    const PAGE_SIZE: &str = "STREAMLING__CLICKHOUSE_SOURCE__PAGE_SIZE";
    let opts = restart_opts(backend, &ctx).env(PAGE_SIZE, "50");

    let first_run = async {
        let opts = opts.clone().env(PAGE_SIZE, page_size);
        run_until_crash(&ctx, &pipeline, opts, crash).await;
        let sent = "SELECT count(*) FROM public.running_totals";
        let sent = ctx.postgres.count(sent).await.expect("no rows");
        assert!(
            if crash_in == CrashIn::Live {
                sent > archived
            } else {
                sent < archived
            },
            "the crash came after {sent} rows, and {archived} are in ClickHouse"
        );
    };
    let (rows, status) = if crash_in == CrashIn::ClickHouse {
        first_run.await;
        let run = ctx.run_pipeline_with_opts(&pipeline, opts.clone());
        (archived, run.await)
    } else {
        let rows = produce_amounts_past(&ctx.kafka, archived, first_run).await;
        let all = wait_for_totals(&ctx, rows);
        let run = ctx.run_pipeline_with_sigterm_when(&pipeline, opts.clone(), all, EXIT_DEADLINE);
        (rows, run.await.map(|(status, _)| status))
    };
    assert!(status.expect("The second run failed").success());
    assert_uninterrupted_totals(&ctx, rows).await;
}
