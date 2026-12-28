//! The ClickHouse, Kafka and schema registry that the restart tests read from,
//! within the test's own process so that they need no setup.

use super::{Row, row};
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{StatusCode, Uri};
use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray, UInt32Array};
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider as _};
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::prelude::SessionContext;
use rdkafka::ClientConfig;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{BaseProducer, BaseRecord, DefaultProducerContext, Producer as _};
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

/// The columns of a [`Row`]. The archive is sorted by `block`, which has gaps:
/// a page spans at least 100 of them.
const COLUMNS: [&str; 5] = ["block", "seq", "id", "k", "num"];
pub(super) const BLOCKS_PER_ROW: u64 = 5;
/// Rows on one page of the ClickHouse source.
pub(super) const PAGE: usize = 20;
/// The topic of the live rows, and their partition.
pub(super) const TOPIC: &str = "live";

fn values(seq: u64) -> [i64; COLUMNS.len()] {
    let Row { seq, id, k, num } = row(seq);
    [seq * BLOCKS_PER_ROW, seq, id, k, num].map(|value| value as i64)
}

pub(super) struct Servers {
    pub(super) http: String,
    pub(super) brokers: String,
    kafka: MockCluster<'static, DefaultProducerContext>,
    _runtime: tokio::runtime::Runtime,
}

impl Servers {
    /// ClickHouse `tables` with these rows of the source, and a topic with those
    /// from `live` on. ClickHouse's `kafka_offsets` ends before `offset`.
    pub(super) fn start(tables: &[(&str, Range<u64>)], live: Range<u64>, offset: u32) -> Self {
        let kafka = MockCluster::new(1).unwrap();
        kafka.create_topic(TOPIC, 1, 1).unwrap();
        produce(&kafka, live.map(|seq| confluent_avro(&values(seq))));
        // The live rows come well after the consumer starts.
        kafka
            .broker_round_trip_time(1, Duration::from_millis(100))
            .unwrap();

        let database = clickhouse(tables, offset);
        let app = Router::new().fallback(respond).with_state(database);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let http = format!("http://{}", listener.local_addr().unwrap());
        runtime.spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            http,
            brokers: kafka.bootstrap_servers(),
            kafka,
            _runtime: runtime,
        }
    }

    /// Has the topic drop its rows, as retention does. The mock keeps 5 MB of a
    /// partition.
    pub(super) fn drop_rows(&self) {
        produce(&self.kafka, (0..7).map(|_| vec![0; 900_000]));
    }

    /// The broker answers the next fetch of a consumer with `error`.
    pub(super) fn fail_the_next_fetch(&self, error: RDKafkaRespErr) {
        self.kafka.request_errors(RDKafkaApiKey::Fetch, &[error]);
    }
}

fn produce(
    kafka: &MockCluster<'static, DefaultProducerContext>,
    payloads: impl Iterator<Item = Vec<u8>>,
) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", kafka.bootstrap_servers())
        .create()
        .unwrap();
    for payload in payloads {
        let record = BaseRecord::<(), [u8]>::to(TOPIC).payload(&payload);
        producer.send(record).map_err(|(error, _)| error).unwrap();
    }
    producer.flush(Duration::from_secs(10)).unwrap();
}

/// DataFusion with the tables that the source reads, its own ones and those of
/// ClickHouse.
fn clickhouse(tables: &[(&str, Range<u64>)], offset: u32) -> SessionContext {
    let table = |columns: Vec<(&str, ArrayRef)>| {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap())
    };
    let database = SessionContext::new();
    let names: Vec<&str> = tables.iter().map(|(name, _)| *name).collect();
    for (name, seqs) in tables {
        let rows: Vec<_> = seqs.clone().map(values).collect();
        let column = |(at, name)| {
            let column: Int64Array = rows.iter().map(|row| Some(row[at])).collect();
            (
                name,
                Arc::new(Int64Array::new(column.values().clone(), None)) as ArrayRef,
            )
        };
        let columns = COLUMNS.into_iter().enumerate().map(column).collect();
        database.register_table(*name, table(columns)).unwrap();
    }
    let offsets = table(vec![
        ("topic", Arc::new(StringArray::from(vec![TOPIC]))),
        ("partition", Arc::new(Int32Array::from(vec![0]))),
        ("offset", Arc::new(UInt32Array::from(vec![offset]))),
    ]);
    database.register_table("kafka_offsets", offsets).unwrap();

    let each = |value: &str| Arc::new(StringArray::from(vec![value; names.len()])) as ArrayRef;
    let system = MemorySchemaProvider::new();
    let system_tables = table(vec![
        ("database", each("default")),
        ("name", Arc::new(StringArray::from(names.clone()))),
        ("sorting_key", each("block")),
        ("engine_full", each("MergeTree ORDER BY block")),
    ]);
    system
        .register_table("tables".to_string(), system_tables)
        .unwrap();
    let catalog = database.catalog("datafusion").unwrap();
    catalog.register_schema("system", Arc::new(system)).unwrap();
    database
}

async fn respond(
    State(database): State<SessionContext>,
    uri: Uri,
    Query(params): Query<HashMap<String, String>>,
) -> (StatusCode, Vec<u8>) {
    let result = match params.get("query") {
        Some(query) => select(&database, query).await,
        None => schema_registry(uri.path()),
    };
    match result {
        Ok(body) => (StatusCode::OK, body),
        Err(error) => (StatusCode::BAD_REQUEST, error.into_bytes()),
    }
}

/// The result of a ClickHouse query as an Arrow file, except for the names of
/// the columns, which come as text.
async fn select(database: &SessionContext, query: &str) -> Result<Vec<u8>, String> {
    if query.contains("FROM system.columns") {
        return Ok(COLUMNS.join("\n").into_bytes());
    }
    let sql = query
        .replace("FORMAT Arrow", "")
        .replace("count()", "count(1)");
    let run = async {
        let result = database.sql(&sql).await?;
        let schema = Arc::clone(result.schema().inner());
        let mut writer = FileWriter::try_new(Vec::new(), &schema)?;
        for batch in result.collect().await? {
            writer.write(&batch)?;
        }
        writer.finish()?;
        Ok(writer.into_inner()?)
    };
    run.await
        .map_err(|error: DataFusionError| format!("{query}: {error}"))
}

fn schema_registry(path: &str) -> Result<Vec<u8>, String> {
    let fields: Vec<_> = COLUMNS
        .iter()
        .map(|name| serde_json::json!({ "name": name, "type": "long" }))
        .collect();
    let schema = serde_json::json!({ "type": "record", "name": "Row", "fields": fields });
    let subject = format!("{TOPIC}-value");
    let response = match path.rsplit('/').next() {
        Some("versions") => serde_json::json!([1]),
        _ if path.contains(&subject) || path.contains("/schemas/ids/1") => serde_json::json!({
            "subject": subject,
            "version": 1,
            "id": 1,
            "schema": schema.to_string(),
        }),
        _ => return Err(format!("no response to {path}")),
    };
    Ok(response.to_string().into_bytes())
}

/// Avro `long`s, with the header that names schema 1 of the registry.
fn confluent_avro(values: &[i64]) -> Vec<u8> {
    let mut bytes = vec![0, 0, 0, 0, 1];
    for value in values {
        let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
        while zigzag >= 0x80 {
            bytes.push(zigzag as u8 | 0x80);
            zigzag >>= 7;
        }
        bytes.push(zigzag as u8);
    }
    bytes
}
