use anyhow::Context;
use config::{Config, ConfigError, Environment, File, FileFormat};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use schema_registry_converter::async_impl::schema_registry::SrSettings;
use serde::{Deserialize as SerdeDeserialize, Deserializer, de::Error as DeError};
use serde_derive::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use std::fmt::Formatter;
use std::num::NonZeroUsize;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

fn default_sslmode() -> String {
    "require".to_string()
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum StateBackendType {
    InMemory,
    Postgres,
    Sqlite,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct PostgresStateBackendConfig {
    pub host: String,
    pub port: u16,
    pub db: String,
    pub user: String,
    pub password: String,
    #[serde(default = "default_sslmode")]
    pub sslmode: String,
    pub max_connections: Option<u32>,
    pub state_schema_name: Option<String>,
    pub state_table_name: Option<String>,
    /// Ceiling on waiting for a pool connection, in seconds. When unset, the
    /// engine derives it from the shutdown budget at startup (see the state
    /// backend construction in `streamling`) so a state-backend outage is
    /// always reportable inside the drain window — sqlx's own 30s default
    /// out-waits every budget below ~42s of grace.
    pub acquire_timeout_secs: Option<u64>,
    /// Ceiling on a single state statement, in seconds, enforced on the
    /// client; a statement that exceeds it is retried once on a fresh
    /// connection. Defaults to 60 s in the backend.
    pub statement_timeout_secs: Option<u64>,
}

impl std::fmt::Debug for PostgresStateBackendConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let masked_password = if self.password.len() > 5 {
            format!("*****{}", &self.password[self.password.len() - 5..])
        } else {
            "*****".to_string()
        };
        f.debug_struct("PostgresStateBackendConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("db", &self.db)
            .field("user", &self.user)
            .field("password", &masked_password)
            .field("sslmode", &self.sslmode)
            .field("max_connections", &self.max_connections)
            .field("state_schema_name", &self.state_schema_name)
            .field("state_table_name", &self.state_table_name)
            .field("acquire_timeout_secs", &self.acquire_timeout_secs)
            .field("statement_timeout_secs", &self.statement_timeout_secs)
            .finish()
    }
}

impl PostgresStateBackendConfig {
    pub fn connection_url(&self) -> String {
        postgres_connection_url(
            self.host.clone(),
            self.port,
            self.db.clone(),
            self.user.clone(),
            self.password.clone(),
            self.sslmode.clone(),
        )
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct SqliteStateBackendConfig {
    pub database_path: String,
    pub max_connections: Option<u32>,
    pub state_table_name: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StateBackendConfig {
    pub backend_type: StateBackendType,
    pub postgres: Option<PostgresStateBackendConfig>,
    pub sqlite: Option<SqliteStateBackendConfig>,
}

impl StateBackendConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        match self.backend_type {
            StateBackendType::Postgres if self.postgres.is_none() => Err(ConfigError::Message(
                "Postgres backend type requires postgres configuration".to_string(),
            )),
            StateBackendType::Sqlite if self.sqlite.is_none() => Err(ConfigError::Message(
                "Sqlite backend type requires sqlite configuration".to_string(),
            )),
            _ => Ok(()),
        }
    }
}

impl Default for StateBackendConfig {
    fn default() -> Self {
        Self {
            backend_type: StateBackendType::InMemory,
            postgres: None,
            sqlite: None,
        }
    }
}

#[derive(Debug, Serialize, Clone, Default)]
pub enum DynamicTableBackendType {
    InMemory,
    #[default]
    Postgres,
}

impl<'de> SerdeDeserialize<'de> for DynamicTableBackendType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s: String = String::deserialize(deserializer)?;
        match normalize_backend_type(&s).as_str() {
            "inmemory" => Ok(DynamicTableBackendType::InMemory),
            "postgres" => Ok(DynamicTableBackendType::Postgres),
            _ => Err(DeError::custom(format!(
                "invalid dynamic table backend_type '{}' (expected 'Postgres' or 'InMemory')",
                s
            ))),
        }
    }
}

/// Normalize to case-insensitive, remove non-alphanumeric to allow "in_memory", "In-Memory", etc.
fn normalize_backend_type(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_lowercase()
}

/// Storage backend of a `table` transform. Separate from
/// [`DynamicTableBackendType`], which defaults to Postgres and would accept
/// backends a table does not implement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableBackendType {
    InMemory,
    /// The id of a table backend a plugin library provides.
    Plugin(String),
}

impl<'de> SerdeDeserialize<'de> for TableBackendType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s: String = String::deserialize(deserializer)?;
        match normalize_backend_type(&s).as_str() {
            "inmemory" => Ok(TableBackendType::InMemory),
            "" => Err(DeError::custom(
                "table backend_type must be 'in_memory' or a table backend plugin's id",
            )),
            _ => Ok(TableBackendType::Plugin(s)),
        }
    }
}

// TODO: perhaps this can be merged with PostgresStateBackendConfig

/// Freshness-check debounce window (ms) for the postgres dynamic table cache,
/// applied when neither the topology's `cache_refresh_debounce_ms` nor the
/// global `dynamic_table_backend.postgres.cache_refresh_debounce_ms` is set.
/// An explicit 0 (topology or global) still disables the window.
pub const DEFAULT_CACHE_REFRESH_DEBOUNCE_MS: u64 = 1000;

#[derive(Serialize, Deserialize, Clone)]
pub struct PostgresDynamicTableBackendConfig {
    pub host: String,
    pub port: u16,
    pub db: String,
    pub user: String,
    pub password: String,
    #[serde(default = "default_sslmode")]
    pub sslmode: String,
    pub max_connections: Option<u32>,
    pub dt_schema_name: Option<String>,
    /// Global default for incremental in-memory caching of dynamic tables.
    ///
    /// Individual `dynamic_table` transforms may override this per topology via
    /// their `cache` field; when that field is omitted the global value applies.
    /// Caching is only ever active when the table sets `time_column`.
    #[serde(default)]
    pub cache_enabled: bool,
    /// Global default for the cache freshness-check debounce window in
    /// milliseconds (see `cache_refresh_debounce_ms` on dynamic_table
    /// transforms). Individual transforms override this via their own field;
    /// when that field is omitted the global value applies. When neither is
    /// set, `DEFAULT_CACHE_REFRESH_DEBOUNCE_MS` (1000ms) applies; set 0
    /// explicitly to re-check on every batch. Settable via the
    /// `STREAMLING__DYNAMIC_TABLE_BACKEND__POSTGRES__CACHE_REFRESH_DEBOUNCE_MS`
    /// environment variable.
    #[serde(default)]
    pub cache_refresh_debounce_ms: Option<u64>,
}

impl std::fmt::Debug for PostgresDynamicTableBackendConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let masked_password = if self.password.len() > 5 {
            format!("*****{}", &self.password[self.password.len() - 5..])
        } else {
            "*****".to_string()
        };
        f.debug_struct("PostgresDynamicTableBackendConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("db", &self.db)
            .field("user", &self.user)
            .field("password", &masked_password)
            .field("sslmode", &self.sslmode)
            .field("max_connections", &self.max_connections)
            .field("dt_schema_name", &self.dt_schema_name)
            .field("cache_enabled", &self.cache_enabled)
            .field("cache_refresh_debounce_ms", &self.cache_refresh_debounce_ms)
            .finish()
    }
}

impl PostgresDynamicTableBackendConfig {
    pub fn connection_url(&self) -> String {
        postgres_connection_url(
            self.host.clone(),
            self.port,
            self.db.clone(),
            self.user.clone(),
            self.password.clone(),
            self.sslmode.clone(),
        )
    }
}

pub fn postgres_connection_url(
    host: String,
    port: u16,
    db: String,
    user: String,
    password: String,
    sslmode: String,
) -> String {
    let encoded_user = utf8_percent_encode(user.as_str(), NON_ALPHANUMERIC);
    let encoded_password = utf8_percent_encode(password.as_str(), NON_ALPHANUMERIC);

    let base_url = format!(
        "postgres://{}:{}@{}:{}/{}",
        encoded_user, encoded_password, host, port, db
    );

    if !sslmode.is_empty() {
        format!("{}?sslmode={}", base_url, sslmode)
    } else {
        base_url
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct DynamicTableBackendConfig {
    pub postgres: Option<PostgresDynamicTableBackendConfig>,
    /// Maximum number of entries to process in a single query. If a batch exceeds this,
    /// it will be split into multiple concurrent queries. If None, defaults to 1000.
    pub max_batch_size: Option<usize>,
}

#[derive(Clone, Deserialize)]
pub struct KafkaConfig {
    pub brokers: String,
    pub security_protocol: String,
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    /// Schema registry URL. Required for Avro format, optional for JSON format.
    pub schema_registry_url: Option<String>,
    pub schema_registry_username: Option<String>,
    pub schema_registry_password: Option<String>,
    pub consumer_group_id: Option<String>, // Source only property
    pub client_id: Option<String>,
    pub lag_report_interval_ms: Option<u64>,
}

impl std::fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mask = |opt: &Option<String>| -> Option<String> {
            opt.as_ref().map(|s| {
                if s.len() > 5 {
                    format!("*****{}", &s[s.len() - 5..])
                } else {
                    "*****".to_string()
                }
            })
        };
        f.debug_struct("KafkaConfig")
            .field("brokers", &self.brokers)
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field("sasl_password", &mask(&self.sasl_password))
            .field("schema_registry_url", &self.schema_registry_url)
            .field("schema_registry_username", &self.schema_registry_username)
            .field(
                "schema_registry_password",
                &mask(&self.schema_registry_password),
            )
            .field("consumer_group_id", &self.consumer_group_id)
            .field("client_id", &self.client_id)
            .finish()
    }
}

impl KafkaConfig {
    /// Returns schema registry settings if a schema registry URL is configured.
    /// Returns None if no schema registry URL is set (e.g., when using JSON format).
    ///
    /// Cached per (url, username, password) for the life of the process:
    /// building one constructs a `reqwest::Client`, which parses the system CA
    /// bundle, and every Kafka source asks for one at startup. `SrSettings`
    /// clones around an `Arc`'d client, so the clones share a connection pool.
    pub fn get_schema_registry_settings(&self) -> Option<SrSettings> {
        let url = self.schema_registry_url.as_ref()?;
        let key = (
            url.clone(),
            self.schema_registry_username.clone(),
            self.schema_registry_password.clone(),
        );

        // Held across the build on purpose: sources are constructed
        // concurrently, and a check-then-insert would let them all miss at
        // once and build a client each.
        let mut cache = SCHEMA_REGISTRY_SETTINGS
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(settings) = cache.get(&key) {
            return Some(settings.clone());
        }

        let mut builder = SrSettings::new_builder(url.clone());

        if let (Some(username), Some(password)) = (
            &self.schema_registry_username,
            &self.schema_registry_password,
        ) {
            builder.set_basic_authorization(username, Some(password.as_str()));
        }

        let settings = builder
            .build()
            .expect("failed to build schema registry settings from KafkaConfig");
        cache.insert(key, settings.clone());
        Some(settings)
    }
}

/// Process-wide cache behind [`KafkaConfig::get_schema_registry_settings`],
/// keyed by (url, username, password).
type SchemaRegistryKey = (String, Option<String>, Option<String>);
static SCHEMA_REGISTRY_SETTINGS: OnceLock<Mutex<HashMap<SchemaRegistryKey, SrSettings>>> =
    OnceLock::new();

/// Compression codec applied by the Kafka sink's producer (librdkafka
/// `compression.type`). Defaults to `lz4`, which is the historical built-in
/// behavior. Parsing is case-insensitive so env-var overrides arriving as
/// strings work.
///
/// Only the codecs that librdkafka always links are exposed: `none`, `gzip`,
/// and `lz4`. `gzip` (or `none`) is needed for brokers that don't accept lz4.
/// `snappy`/`zstd` are intentionally omitted for now — `zstd` in particular
/// requires libzstd to be linked at build time — and can be added once that is
/// verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KafkaCompression {
    None,
    Gzip,
    #[default]
    Lz4,
}

impl KafkaCompression {
    /// The librdkafka `compression.type` value for this codec.
    pub fn as_str(self) -> &'static str {
        match self {
            KafkaCompression::None => "none",
            KafkaCompression::Gzip => "gzip",
            KafkaCompression::Lz4 => "lz4",
        }
    }
}

impl<'de> SerdeDeserialize<'de> for KafkaCompression {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.trim().to_lowercase().as_str() {
            "none" => Ok(KafkaCompression::None),
            "gzip" => Ok(KafkaCompression::Gzip),
            "lz4" => Ok(KafkaCompression::Lz4),
            other => Err(DeError::custom(format!(
                "unknown Kafka compression `{}`; expected `none`, `gzip`, or `lz4`",
                other
            ))),
        }
    }
}

/// Wire-format compression to apply to outbound HTTP request bodies sent to
/// ClickHouse. Accepted values: `"none"`, `"gzip"`, `"zstd"` (default), or
/// `"lz4"`. Parsing is case-insensitive so env-var overrides arriving as
/// strings work. The gzip compression *level* is configured separately via
/// `compression_level`; `zstd` uses its default level (3) and `lz4` (frame
/// format) has no level knob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ClickHouseCompression {
    None,
    #[default]
    Zstd,
    Gzip,
    Lz4,
}

impl<'de> SerdeDeserialize<'de> for ClickHouseCompression {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.trim().to_lowercase().as_str() {
            "none" => Ok(ClickHouseCompression::None),
            "zstd" => Ok(ClickHouseCompression::Zstd),
            "gzip" => Ok(ClickHouseCompression::Gzip),
            "lz4" => Ok(ClickHouseCompression::Lz4),
            other => Err(DeError::custom(format!(
                "unknown ClickHouse compression `{}`; expected `none`, `gzip`, `zstd`, or `lz4`",
                other
            ))),
        }
    }
}

/// gzip compression level, 0–9. flate2's `Compression::default()` is 6, which
/// is also our default. 0 means no compression (gzip framing only), 1 is
/// fastest, 9 is best ratio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GzipCompressionLevel(u32);

impl GzipCompressionLevel {
    pub const MAX: u32 = 9;

    pub fn as_u32(self) -> u32 {
        self.0
    }
}

impl Default for GzipCompressionLevel {
    fn default() -> Self {
        Self(6)
    }
}

impl<'de> SerdeDeserialize<'de> for GzipCompressionLevel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let level = u32::deserialize(deserializer)?;
        if level > Self::MAX {
            return Err(DeError::custom(format!(
                "compression_level must be 0–{}, got {}",
                Self::MAX,
                level
            )));
        }
        Ok(Self(level))
    }
}

/// Per-column directive on a sink (or hybrid). Today only `coerce_to`
/// is recognized; the YAML grammar reserves room for future variants.
///
/// Example:
///
/// ```yaml
/// sinks:
///   analytics:
///     type: clickhouse
///     columns:
///       - name: amount
///         coerce_to: string
/// ```
///
/// `coerce_to: string` is the opt-in for emitting a wide-precision
/// decimal_arb column to a destination that cannot hold it natively
/// (e.g. ClickHouse `Decimal` capped at 76 digits). Without the
/// directive, the pipeline is rejected at config load.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ColumnDirective {
    pub name: String,
    /// Optional coercion the sink applies when emitting this column.
    pub coerce_to: Option<CoercionTarget>,
}

/// Allowed values for `coerce_to:`. Only `string` exists in v1 — future
/// variants would land here.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CoercionTarget {
    /// Emit the column as a string field on the destination, encoded as
    /// canonical decimal text. Required for wide-precision decimal_arb
    /// columns flowing into ClickHouse / Protobuf / other destinations
    /// that lack native arbitrary-precision decimals.
    String,
}

impl ColumnDirective {
    /// Look up directives for a specific column name in a list. Returns
    /// `None` if the column has no entry; this is the "no opt-in" case
    /// and the connector capability matrix decides what to do.
    pub fn find<'a>(
        directives: Option<&'a [ColumnDirective]>,
        column: &str,
    ) -> Option<&'a ColumnDirective> {
        directives?.iter().find(|d| d.name == column)
    }

    /// Convenience: returns true iff this directive sets `coerce_to: string`.
    pub fn coerces_to_string(&self) -> bool {
        matches!(self.coerce_to, Some(CoercionTarget::String))
    }
}

#[derive(Clone, Deserialize)]
pub struct ClickHouseConfig {
    pub url: String,
    pub database: String,
    pub user: String,
    pub password: String,
    /// Wire compression for INSERTs. Accepts `"none"`, `"gzip"`, `"zstd"`
    /// (default), or `"lz4"`. Set here for the global default; optionally
    /// override per sink via the pipeline YAML.
    #[serde(default)]
    pub compression: ClickHouseCompression,
    /// gzip compression level, 0–9. Defaults to 6 (`flate2::Compression::default()`).
    /// Applies to `"gzip"` only; ignored for `"none"`, `"zstd"` (uses its
    /// default level 3), and `"lz4"` (frame format has no level knob).
    #[serde(default)]
    pub compression_level: GzipCompressionLevel,
    /// Per-column directives applied to outgoing rows on the sink side.
    /// See [`ColumnDirective`] for the supported keys.
    ///
    /// Accepts either a YAML/JSON list of directives (config-file shape) or
    /// a JSON-encoded string of the same (env-var shape, e.g.
    /// `STREAMLING__CLICKHOUSE_SINK__COLUMNS='[{"name":"amount","coerce_to":"string"}]'`).
    #[serde(default, deserialize_with = "deserialize_optional_column_directives")]
    pub columns: Option<Vec<ColumnDirective>>,
}

#[derive(Clone, Deserialize)]
pub struct ClickHouseSourceConfig {
    #[serde(flatten)]
    pub connection: ClickHouseConfig,
    pub page_size: Option<usize>,
    /// Width of the first range on the first sorting key (e.g. block_number)
    /// that the source reads. When set, the scan starts at this width and skips
    /// the up-front row-count probe. After the first page the width adapts to
    /// `page_size`, query time, and page bytes. When unset, the first width is
    /// sized from a row-count probe to about `page_size` rows. Values below 100
    /// are raised to 100. Only applies when the first sorting key is a numeric type.
    #[serde(alias = "block_range")]
    pub sort_key_range: Option<i64>,
}

/// Global defaults for every ClickHouse sink in the pipeline. Connection fields
/// are flattened, so `clickhouse_sink.url` / `STREAMLING__CLICKHOUSE_SINK__URL`
/// keep working unchanged.
///
/// `deny_unknown_fields` is deliberately absent: serde rejects it alongside
/// `flatten`, since the flattened struct is what consumes the "unknown" keys.
#[derive(Clone, Deserialize)]
pub struct ClickHouseSinkConfig {
    #[serde(flatten)]
    pub connection: ClickHouseConfig,
    /// Rows per INSERT for sinks that omit `batch_size` in the pipeline YAML.
    /// The old fallback (the global `record_batch_size`, 1000) caps row-heavy
    /// backfills well below what ClickHouse will accept; 100k measured ~12x
    /// higher throughput on transaction-shaped data (STRM-6530). Override with
    /// `STREAMLING__CLICKHOUSE_SINK__BATCH_SIZE`.
    pub batch_size: u32,
    /// Flush interval for sinks that omit `batch_flush_interval`, as a
    /// humantime duration (`"1s"`, `"500ms"`). Bounds tail latency for
    /// low-volume pipelines that would never fill a `batch_size` batch.
    /// Override with `STREAMLING__CLICKHOUSE_SINK__BATCH_FLUSH_INTERVAL`.
    pub batch_flush_interval: String,
}

impl ClickHouseSinkConfig {
    /// Parses `batch_flush_interval` into a `Duration`.
    ///
    /// Called during `AppConfig` load so a malformed value (typically a typo in
    /// `STREAMLING__CLICKHOUSE_SINK__BATCH_FLUSH_INTERVAL`) fails startup with a
    /// clear message, instead of surviving until the first ClickHouse sink is
    /// planned.
    pub fn parsed_batch_flush_interval(&self) -> anyhow::Result<Duration> {
        humantime::parse_duration(&self.batch_flush_interval).with_context(|| {
            format!(
                "clickhouse_sink.batch_flush_interval must be a duration like \"1s\" or \"500ms\", got '{}'",
                self.batch_flush_interval
            )
        })
    }
}

impl std::fmt::Debug for ClickHouseSinkConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseSinkConfig")
            .field("connection", &self.connection)
            .field("batch_size", &self.batch_size)
            .field("batch_flush_interval", &self.batch_flush_interval)
            .finish()
    }
}

impl std::fmt::Debug for ClickHouseConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let masked_password = if self.password.len() > 5 {
            format!("*****{}", &self.password[self.password.len() - 5..])
        } else {
            "*****".to_string()
        };
        f.debug_struct("ClickHouseConfig")
            .field("url", &self.url)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &masked_password)
            .field("compression", &self.compression)
            .field("compression_level", &self.compression_level)
            .finish()
    }
}

impl std::fmt::Debug for ClickHouseSourceConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseSourceConfig")
            .field("connection", &self.connection)
            .field("page_size", &self.page_size)
            .finish()
    }
}

/// Tunables for the `file` source.
#[derive(Debug, Deserialize, Clone)]
pub struct FileSourceConfig {
    /// How many discovered files are sampled to detect the Hive partition
    /// layout. The sample has to agree on the layout, so a larger value catches
    /// a mixed prefix at the cost of a longer listing before the first scan.
    #[serde(
        default = "default_partition_sample_size",
        deserialize_with = "deserialize_partition_sample_size"
    )]
    pub partition_sample_size: NonZeroUsize,
}

fn default_partition_sample_size() -> NonZeroUsize {
    NonZeroUsize::new(10).expect("10 is non-zero")
}

/// The config crate doesn't attach the key path to deserialization errors, so
/// serde's own `NonZeroUsize` error wouldn't say which setting is wrong.
fn deserialize_partition_sample_size<'de, D>(deserializer: D) -> Result<NonZeroUsize, D::Error>
where
    D: Deserializer<'de>,
{
    NonZeroUsize::new(usize::deserialize(deserializer)?)
        .ok_or_else(|| D::Error::custom("file_source.partition_sample_size must be at least 1"))
}

impl Default for FileSourceConfig {
    fn default() -> Self {
        Self {
            partition_sample_size: default_partition_sample_size(),
        }
    }
}

/// Tunables for `table` transforms.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct TableConfig {
    /// Minimum time between a windowed table's GC passes, as a humantime
    /// duration (`"1s"`, `"500ms"`). Shorter evicts expired rows sooner, at
    /// the cost of more passes.
    #[serde(deserialize_with = "deserialize_window_gc_interval")]
    pub window_gc_interval: Duration,
    /// Settings of the table backends plugins provide, by backend id. Every
    /// table on a backend gets its settings as the backend's options.
    #[serde(default)]
    pub backends: HashMap<String, HashMap<String, String>>,
}

/// The config crate doesn't attach the key path to deserialization errors, so
/// the message names the setting itself.
fn deserialize_window_gc_interval<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    humantime::parse_duration(&value)
        .ok()
        .filter(|interval| !interval.is_zero())
        .ok_or_else(|| {
            D::Error::custom(format!(
                "table.window_gc_interval must be a positive duration like \"1s\" or \"500ms\", got '{value}'"
            ))
        })
}

#[derive(Debug, Deserialize, Clone)]
pub struct PrintSinkConfig {
    pub sample_every: u32,
    pub num_records_before_stop: Option<u64>,
}

#[derive(Deserialize, Clone)]
pub struct PostgresSinkConfig {
    pub host: String,
    pub port: String,
    pub user: String,
    pub pass: String,
    pub db: String,
    pub sslmode: String,
    pub batch_flush_interval: String, // milliseconds
    pub batch_size: u32,
    #[serde(default = "default_statement_timeout_secs")]
    pub statement_timeout_secs: u64,
    #[serde(default = "default_pool_acquire_timeout_secs")]
    pub pool_acquire_timeout_secs: u64,
    #[serde(default = "default_pool_idle_timeout_secs")]
    pub pool_idle_timeout_secs: u64,
    #[serde(default = "default_pool_max_lifetime_secs")]
    pub pool_max_lifetime_secs: u64,
}

fn default_statement_timeout_secs() -> u64 {
    60
}
fn default_pool_acquire_timeout_secs() -> u64 {
    30
}
fn default_pool_idle_timeout_secs() -> u64 {
    600
}
fn default_pool_max_lifetime_secs() -> u64 {
    1800
}

impl std::fmt::Debug for PostgresSinkConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let masked_pass = if self.pass.len() > 5 {
            format!("*****{}", &self.pass[self.pass.len() - 5..])
        } else {
            "*****".to_string()
        };
        f.debug_struct("PostgresSinkConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("pass", &masked_pass)
            .field("db", &self.db)
            .field("sslmode", &self.sslmode)
            .field("batch_flush_interval", &self.batch_flush_interval)
            .field("batch_size", &self.batch_size)
            .field("statement_timeout_secs", &self.statement_timeout_secs)
            .field("pool_acquire_timeout_secs", &self.pool_acquire_timeout_secs)
            .field("pool_idle_timeout_secs", &self.pool_idle_timeout_secs)
            .field("pool_max_lifetime_secs", &self.pool_max_lifetime_secs)
            .finish()
    }
}

impl PostgresSinkConfig {
    pub fn get_secure_config(&self) -> HashMap<String, String> {
        HashMap::from([
            ("host".to_string(), self.host.clone()),
            ("port".to_string(), self.port.clone()),
            ("user".to_string(), self.user.clone()),
            ("pass".to_string(), self.pass.clone()),
            ("db".to_string(), self.db.clone()),
            (
                "batch_flush_interval".to_string(),
                self.batch_flush_interval.clone(),
            ),
            ("batch_size".to_string(), self.batch_size.to_string()),
            ("sslmode".to_string(), self.sslmode.to_string()),
        ])
    }

    /// Client-side bound for a single statement execution.
    ///
    /// `statement_timeout_secs` is enforced by the server and cannot fire when
    /// the connection is dead (e.g. a middlebox silently dropped the flow), so
    /// sinks additionally bound the await client-side. Derived as 2x the
    /// server-side timeout so the server-side timeout fires first whenever the
    /// server is reachable (the 2x headroom also covers wire upload time,
    /// which the server-side timeout does not measure).
    ///
    /// `statement_timeout_secs = 0` means "no timeout" and is honored here
    /// too (`None`): a statement legitimately slower than any fixed bound
    /// would otherwise be killed and retried forever. Users who disable the
    /// server timeout opt out of the client bound as well.
    pub fn client_statement_timeout(&self) -> Option<std::time::Duration> {
        match self.statement_timeout_secs {
            0 => None,
            s => Some(std::time::Duration::from_secs(s.saturating_mul(2))),
        }
    }
}

impl Default for PostgresSinkConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_string(),
            port: "5432".to_string(),
            user: "postgres".to_string(),
            pass: "password".to_string(),
            db: "postgres".to_string(),
            sslmode: "disable".to_string(),
            batch_flush_interval: "1000".to_string(),
            batch_size: 1000,
            statement_timeout_secs: default_statement_timeout_secs(),
            pool_acquire_timeout_secs: default_pool_acquire_timeout_secs(),
            pool_idle_timeout_secs: default_pool_idle_timeout_secs(),
            pool_max_lifetime_secs: default_pool_max_lifetime_secs(),
        }
    }
}

/// Normalizes a topology node name to the key the config crate produces for a
/// `STREAMLING__<SINK_TYPE>_SINK_CONNECTIONS__<NODE_NAME>__<FIELD>` env var.
///
/// The config crate lowercases env var names and splits them on `__`, so a node
/// name has to survive both: non-alphanumeric characters become `_` and runs of
/// `_` collapse into one. `my-sink`, `my_sink` and `my__sink` therefore all
/// resolve to `my_sink`. streamling-agent applies the same normalization when it
/// writes the env vars, and rejects a pipeline whose sink names collide once
/// normalized, so one key never stands for two different destinations.
pub fn normalize_sink_key(node_name: &str) -> String {
    let mut key = String::with_capacity(node_name.len());
    for c in node_name.chars() {
        if c.is_alphanumeric() {
            key.push(c.to_ascii_lowercase());
        } else if !key.is_empty() && !key.ends_with('_') {
            key.push('_');
        }
    }
    // A leading or trailing `_` would make the config crate split the env name
    // into an empty segment, so the key could never be looked up.
    if key.ends_with('_') {
        key.pop();
    }
    key
}

/// Connection overrides for one `postgres` / `postgres_aggregate` sink node.
///
/// A streamling process has a single global `postgres_sink` connection, so two
/// postgres sinks in one pipeline used to share one destination: whichever
/// secret the cloud agent flattened into `STREAMLING__POSTGRES_SINK__*` last
/// won, and the other sink silently wrote to the same database (STRM-6516).
/// Each sink's own credentials now arrive under
/// `STREAMLING__POSTGRES_SINK_CONNECTIONS__<SINK_NAME>__*`; fields left unset
/// fall back to the global block, and a sink with no entry at all keeps the
/// global connection verbatim.
#[derive(Deserialize, Clone, Default)]
pub struct PostgresSinkConnection {
    pub host: Option<String>,
    pub port: Option<String>,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub db: Option<String>,
    pub sslmode: Option<String>,
}

impl std::fmt::Debug for PostgresSinkConnection {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSinkConnection")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("pass", &self.pass.as_ref().map(|_| "*****"))
            .field("db", &self.db)
            .field("sslmode", &self.sslmode)
            .finish()
    }
}

impl PostgresSinkConnection {
    fn apply_to(&self, config: &mut PostgresSinkConfig) {
        if let Some(host) = &self.host {
            config.host = host.clone();
        }
        if let Some(port) = &self.port {
            config.port = port.clone();
        }
        if let Some(user) = &self.user {
            config.user = user.clone();
        }
        if let Some(pass) = &self.pass {
            config.pass = pass.clone();
        }
        if let Some(db) = &self.db {
            config.db = db.clone();
        }
        if let Some(sslmode) = &self.sslmode {
            config.sslmode = sslmode.clone();
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExternalHttpHandlerConfig {
    pub trigger_max_count: u32,
    pub operator_timeout_sec: u32,
    pub buffer_size: u32,
    /// Refuse webhook/handler destinations that are, or resolve to, private or
    /// internal addresses (loopback, RFC 1918, link-local, ...).
    #[serde(default)]
    pub block_private_destinations: bool,
    /// Exact hostnames exempt from `block_private_destinations`.
    #[serde(default, deserialize_with = "deserialize_string_list")]
    pub allowed_private_hosts: Vec<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct WasmScriptConfig {
    /// Optional override for the embedded WASM runtime. When unset, the runtime
    /// compiled into the binary is used.
    #[serde(default)]
    pub runtime_wasm_file_path: Option<String>,
}

#[derive(Deserialize, Clone)]
pub struct PluginConfig {
    pub path: Option<String>,
    /// Optional path to a plugin manifest (`streamling-plugins.yaml`) loaded
    /// in addition to `plugin.path`. Runtime manifest loading is opt-in and
    /// requires this field (or `STREAMLING__PLUGIN__MANIFEST`) to be set.
    #[serde(default)]
    pub manifest: Option<String>,
    /// Directory where npm-distributed plugin libraries are cached.
    #[serde(default)]
    pub cache_dir: Option<String>,
    /// When `true`, download and verify missing locked manifest plugins at
    /// startup instead of failing.
    #[serde(default)]
    pub auto_install: bool,
    /// Optional glob allowlist for manifest package names (`None` = unrestricted,
    /// `Some(vec![])` = deny all manifest plugins).
    #[serde(default, deserialize_with = "deserialize_optional_string_list")]
    pub allowed_sources: Option<Vec<String>>,
    /// Default npm registry URL override for plugin resolution.
    #[serde(default)]
    pub registry: Option<String>,
    #[serde(default = "default_plugin_channel_capacity")]
    pub channel_capacity: u32,
    #[serde(default, deserialize_with = "deserialize_string_list")]
    pub preprocessor_ids: Vec<String>,
    #[serde(default)]
    pub preprocessor_options: HashMap<String, HashMap<String, String>>,
    #[serde(default, deserialize_with = "deserialize_string_list")]
    pub side_output_ids: Vec<String>,
    #[serde(default)]
    pub side_output_options: HashMap<String, HashMap<String, String>>,
}

// Plugin options are opaque to the host and may be credentials, so `Debug`
// prints the option names only.
impl std::fmt::Debug for PluginConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        fn option_names(
            options: &HashMap<String, HashMap<String, String>>,
        ) -> std::collections::BTreeMap<&str, std::collections::BTreeSet<&str>> {
            options
                .iter()
                .map(|(id, options)| (id.as_str(), options.keys().map(String::as_str).collect()))
                .collect()
        }
        f.debug_struct("PluginConfig")
            .field("path", &self.path)
            .field("manifest", &self.manifest)
            .field("cache_dir", &self.cache_dir)
            .field("auto_install", &self.auto_install)
            .field("allowed_sources", &self.allowed_sources)
            .field("registry", &self.registry)
            .field("channel_capacity", &self.channel_capacity)
            .field("preprocessor_ids", &self.preprocessor_ids)
            .field(
                "preprocessor_option_names",
                &option_names(&self.preprocessor_options),
            )
            .field("side_output_ids", &self.side_output_ids)
            .field(
                "side_output_option_names",
                &option_names(&self.side_output_options),
            )
            .finish()
    }
}

fn default_plugin_channel_capacity() -> u32 {
    50
}

fn split_comma_list(s: &str) -> Vec<String> {
    s.split(',')
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .collect()
}

/// Accepts either a YAML/JSON list of strings or a single comma-separated string.
/// Env vars are always strings, so a comma separator is the natural encoding for a list
/// (e.g. `STREAMLING__PLUGIN__PREPROCESSOR_IDS="a,b,c"`).
fn deserialize_string_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(SerdeDeserialize)]
    #[serde(untagged)]
    enum StringOrList {
        List(Vec<String>),
        String(String),
    }

    match StringOrList::deserialize(deserializer)? {
        StringOrList::List(list) => Ok(list),
        StringOrList::String(s) => Ok(split_comma_list(&s)),
    }
}

/// Accepts omitted/`null` (`None`), an empty list/`""` (`Some(vec![])`), or a
/// list / comma-separated string (`Some(items)`).
fn deserialize_optional_string_list<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(SerdeDeserialize)]
    #[serde(untagged)]
    enum ListOrString {
        List(Vec<String>),
        String(String),
        Null,
    }

    match Option::<ListOrString>::deserialize(deserializer)? {
        None | Some(ListOrString::Null) => Ok(None),
        Some(ListOrString::List(list)) => Ok(Some(list)),
        Some(ListOrString::String(s)) => Ok(Some(split_comma_list(&s))),
    }
}

/// Accepts either a YAML/JSON sequence of [`ColumnDirective`] entries (the
/// normal config-file shape) or a JSON-encoded string of the same
/// (the env-var shape — env vars are always strings, so a list of
/// structs has to be encoded as JSON text).
///
/// Example env-var: `STREAMLING__CLICKHOUSE_SINK__COLUMNS='[{"name":"amount","coerce_to":"string"}]'`
fn deserialize_optional_column_directives<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<ColumnDirective>>, D::Error>
where
    D: Deserializer<'de>,
{
    use serde::de::Error;

    #[derive(SerdeDeserialize)]
    #[serde(untagged)]
    enum ListOrString {
        List(Vec<ColumnDirective>),
        String(String),
        Null,
    }

    match Option::<ListOrString>::deserialize(deserializer)? {
        None | Some(ListOrString::Null) => Ok(None),
        Some(ListOrString::List(list)) => Ok(Some(list)),
        Some(ListOrString::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                serde_json::from_str::<Vec<ColumnDirective>>(trimmed)
                    .map(Some)
                    .map_err(|e| {
                        D::Error::custom(format!(
                            "failed to parse columns as JSON list of ColumnDirective: {}",
                            e
                        ))
                    })
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenTelemetryMetricsConfig {
    pub ingestion_endpoint: String,
    pub endpoint_protocol: String,
    pub batch_interval_secs: u32,
    pub global_tags: String,
    #[serde(default)]
    pub metric_deny_list: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveDataInspectConfig {
    pub refresh_in_secs: u32,
    pub records_per_topology_node: u32,
}

/// A map of named secrets whose values are masked in `Debug` output.
#[derive(Deserialize, Clone, Default)]
pub struct SecretMap(HashMap<String, String>);

impl std::fmt::Debug for SecretMap {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let masked: HashMap<&str, &str> = self.0.keys().map(|k| (k.as_str(), "*****")).collect();
        f.debug_tuple("SecretMap").field(&masked).finish()
    }
}

impl std::ops::Deref for SecretMap {
    type Target = HashMap<String, String>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct AppConfig {
    pub application_id: String,
    pub log_format: String,
    pub pipeline_definition_location: String,
    pub record_batch_interval_ms: u64,
    pub record_batch_size: u32,
    pub internal_buffer_size: u32,
    /// Bytes a sink or transform batch may hold once view and dictionary values
    /// are copied out; a batch flushes at this size even below its `batch_size`.
    /// Override with `STREAMLING__MAX_BATCH_BYTES`.
    pub max_batch_bytes: u32,
    // Note: only used for integration tests
    // Some supported sinks will stop polling after this many records have been processed
    pub num_records_before_stop: Option<u64>,
    pub checkpoint_interval_sec: u64,
    pub checkpoint_timeout_sec: u64,
    #[serde(default)]
    pub enforce_primary_keys: bool,
    pub state_backend: StateBackendConfig,
    pub dynamic_table_backend: DynamicTableBackendConfig,

    pub external_http_handler: ExternalHttpHandlerConfig,
    pub wasm_script: WasmScriptConfig,
    pub plugin: PluginConfig,
    pub kafka_source: KafkaConfig,
    pub kafka_sink: KafkaConfig,
    pub clickhouse_source: ClickHouseSourceConfig,
    pub clickhouse_sink: ClickHouseSinkConfig,
    #[serde(default)]
    pub file_source: FileSourceConfig,
    pub table: TableConfig,
    pub print_sink: PrintSinkConfig,
    pub postgres_sink: PostgresSinkConfig,
    pub open_telemetry_metrics: OpenTelemetryMetricsConfig,
    pub live_data_inspect_enabled: bool,
    pub live_data_inspect: LiveDataInspectConfig,
    pub admin_api_port: u16,
    /// HTTP header names for named secrets injected by the cloud deployment system.
    ///
    /// Populated from `STREAMLING__HTTP_SECRET_HEADER__<NAME>` environment variables (the config
    /// crate lowercases key names, so `STREAMLING__HTTP_SECRET_HEADER__MY_TOKEN` → `http_secret_header["my_token"]`).
    /// Referenced in pipeline YAML via `secret_name` on webhook/handler nodes.
    #[serde(default)]
    pub http_secret_header: SecretMap,
    /// HTTP header values for named secrets injected by the cloud deployment system.
    ///
    /// Populated from `STREAMLING__HTTP_SECRET_VALUE__<NAME>` environment variables.
    #[serde(default)]
    pub http_secret_value: SecretMap,
    /// Per-sink Postgres connections, keyed by normalized sink node name
    /// (see [`normalize_sink_key`]). Populated from
    /// `STREAMLING__POSTGRES_SINK_CONNECTIONS__<SINK_NAME>__*` env vars; read
    /// via [`AppConfig::postgres_sink_for`].
    #[serde(default)]
    pub postgres_sink_connections: HashMap<String, PostgresSinkConnection>,
    #[serde(default)]
    pub test_settings: TestSettings,
    /// When true, hybrid sources terminate after all bounded phases complete
    /// instead of transitioning to the unbounded source. Defaults to false.
    /// Set via STREAMLING__JOB_MODE env var by streamling-agent when `job: true`.
    #[serde(default)]
    pub job_mode: bool,
    /// How a graceful shutdown treats in-flight data. Set via
    /// STREAMLING__DRAIN_POLICY (`auto` | `drain` | `fast`).
    #[serde(default)]
    pub drain_policy: DrainPolicy,
}

/// Shutdown drain policy: whether a graceful shutdown fully drains and
/// durably checkpoints the in-flight tail, or exits fast and lets the tail
/// replay on restart.
///
/// The trade-off is duplicate-vs-latency, and it splits cleanly by topology:
/// bounded work (job mode, hybrid backfills, bounded table/file scans) never
/// restarts after completing, so its tail has no replay to recover it — it
/// MUST drain. Plain streaming restarts by definition, so at-least-once
/// replay covers its tail and the operator may prefer a fast exit (the
/// duplicate window equals the drained tail, visible only on non-idempotent
/// sinks).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum DrainPolicy {
    /// Derive from the topology: drain when the pipeline has bounded work
    /// (job mode, or any hybrid / ClickHouse / bounded file source),
    /// fast-exit for plain streaming.
    #[default]
    Auto,
    /// Always drain: on shutdown, mint a terminal checkpoint so the drained
    /// tail's offsets commit before exit and a restart does not replay it.
    Drain,
    /// Exit fast: skip the terminal checkpoint (source offsets stay
    /// uncommitted; the drained tail replays on restart) and cap the plugin
    /// flush wait. Sinks still flush what they consumed, scopes still drain,
    /// and the consumer still unsubscribes — this is a clean exit 0, not a
    /// kill. Ignored (with a warning) when the pipeline has bounded work.
    Fast,
}

impl AppConfig {
    /// By default, the application ID is used as the namespace for the state backend.
    /// This can be changed in the future, but be aware that this is a breaking change, and
    /// it would affect existing state.
    pub fn state_backend_namespace(&self) -> &str {
        self.application_id.as_str()
    }

    /// Connection for the `postgres` / `postgres_aggregate` sink node named
    /// `sink_name`: the global `postgres_sink` block with that sink's own
    /// overrides applied. Sinks without an override keep the global connection,
    /// which is the single-destination behavior every pipeline had before
    /// STRM-6516.
    pub fn postgres_sink_for(&self, sink_name: &str) -> PostgresSinkConfig {
        let mut config = self.postgres_sink.clone();
        if let Some(connection) = self
            .postgres_sink_connections
            .get(&normalize_sink_key(sink_name))
        {
            connection.apply_to(&mut config);
        }
        config
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct TestSettings {
    pub telemetry_assertions_enabled: bool,
    pub prometheus_max_attempts: u32,
    pub prometheus_sleep_ms: u64,
}

impl Default for TestSettings {
    fn default() -> Self {
        Self {
            telemetry_assertions_enabled: true,
            prometheus_max_attempts: 30,
            prometheus_sleep_ms: 500,
        }
    }
}

/// Default configuration compiled into the binary so streamling runs with no
/// external config file present. Precedence (low -> high):
///   embedded defaults < optional external file < STREAMLING__* env vars.
const EMBEDDED_DEFAULT_CONFIG: &str = include_str!("../default_config.yaml");

impl AppConfig {
    /// Load using only the embedded defaults plus environment overrides.
    /// No external file is consulted.
    pub fn load() -> anyhow::Result<Self> {
        Self::build(None)
    }

    /// Load embedded defaults, then layer an optional external file on top
    /// (ignored if absent), then environment overrides.
    ///
    /// `config_path` is passed to `File::with_name`, which resolves it relative
    /// to the current working directory and auto-appends a known extension
    /// (.yaml/.yml/.json). A missing file is not an error.
    pub fn load_from_path(config_path: &str) -> anyhow::Result<Self> {
        Self::build(Some(config_path))
    }

    fn build(external_path: Option<&str>) -> anyhow::Result<Self> {
        let mut builder =
            Config::builder().add_source(File::from_str(EMBEDDED_DEFAULT_CONFIG, FileFormat::Yaml));
        if let Some(path) = external_path {
            builder = builder.add_source(File::with_name(path).required(false));
        }
        let config = builder
            .add_source(Environment::with_prefix("streamling").separator("__"))
            .build()
            .context("failed to build configuration")?;
        let app_config: AppConfig = config
            .try_deserialize()
            .context("failed to deserialize configuration")?;
        app_config
            .state_backend
            .validate()
            .context("invalid state backend configuration")?;
        app_config.clickhouse_sink.parsed_batch_flush_interval()?;
        // Arrow `Utf8`/`Binary`/`List` offsets are `i32`: a larger merged batch overflows them.
        anyhow::ensure!(
            (1..i32::MAX as u32).contains(&app_config.max_batch_bytes),
            "max_batch_bytes must be between 1 and {}, got {}",
            i32::MAX - 1,
            app_config.max_batch_bytes
        );
        Ok(app_config.apply_env_overrides())
    }

    fn apply_env_overrides(mut self) -> Self {
        if let Ok(value) = env::var("STREAMLING_ENABLE_TELEMETRY_ASSERTIONS")
            && let Some(flag) = parse_env_bool(&value)
        {
            self.test_settings.telemetry_assertions_enabled = flag;
        }
        if let Ok(value) = env::var("STREAMLING_TEST_PROMETHEUS_MAX_ATTEMPTS")
            && let Ok(parsed) = value.parse::<u32>()
        {
            self.test_settings.prometheus_max_attempts = parsed;
        }
        if let Ok(value) = env::var("STREAMLING_TEST_PROMETHEUS_SLEEP_MS")
            && let Ok(parsed) = value.parse::<u64>()
        {
            self.test_settings.prometheus_sleep_ms = parsed;
        }
        self
    }
}

fn parse_env_bool(value: &str) -> Option<bool> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use config::Config;

    // Serialize env-var mutation across every test that touches the process environment.
    static ENV_LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();

    fn env_guard() -> std::sync::MutexGuard<'static, ()> {
        ENV_LOCK
            .get_or_init(|| std::sync::Mutex::new(()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Verifies that the config crate can populate a HashMap<String, String> field from values
    /// nested under a key — which is the mechanism used to populate AppConfig::http_secret_header and
    /// AppConfig::http_secret_value from STREAMLING__HTTP_SECRET_HEADER__* / STREAMLING__HTTP_SECRET_VALUE__*
    /// environment variables.
    #[test]
    fn test_secret_hashmap_populated_from_config_values() {
        #[derive(serde_derive::Deserialize)]
        struct TestConfig {
            #[serde(default)]
            http_secret_header: HashMap<String, String>,
            #[serde(default)]
            http_secret_value: HashMap<String, String>,
        }

        let config = Config::builder()
            .set_override("http_secret_header.my_token", "Authorization")
            .unwrap()
            .set_override("http_secret_value.my_token", "Bearer abc123")
            .unwrap()
            .build()
            .unwrap();

        let test: TestConfig = config.try_deserialize().unwrap();
        assert_eq!(
            test.http_secret_header.get("my_token"),
            Some(&"Authorization".to_string())
        );
        assert_eq!(
            test.http_secret_value.get("my_token"),
            Some(&"Bearer abc123".to_string())
        );
    }

    /// The embedded defaults, with no external file and no env overrides — a
    /// deterministic starting point for connection-resolution tests.
    fn base_app_config() -> AppConfig {
        Config::builder()
            .add_source(File::from_str(EMBEDDED_DEFAULT_CONFIG, FileFormat::Yaml))
            .build()
            .expect("embedded default config must build")
            .try_deserialize()
            .expect("embedded default config must deserialize into AppConfig")
    }

    #[test]
    fn normalize_sink_key_matches_config_crate_key_shape() {
        // The config crate lowercases and splits on `__`, so every rendering of
        // one sink name has to land on the same key.
        assert_eq!(normalize_sink_key("postgres_prod_txs"), "postgres_prod_txs");
        assert_eq!(normalize_sink_key("Postgres-Prod-Txs"), "postgres_prod_txs");
        assert_eq!(
            normalize_sink_key("postgres__prod__txs"),
            "postgres_prod_txs"
        );
        assert_eq!(normalize_sink_key("pg.prod"), "pg_prod");
        // No empty leading or trailing segment: the config crate would split the
        // env name around it and the key would be unreachable.
        assert_eq!(normalize_sink_key("-pg-prod-"), "pg_prod");
    }

    /// The whole point of the per-sink maps: two postgres sinks in one pipeline
    /// resolve to two different databases instead of sharing whichever secret
    /// the cloud agent flattened last (STRM-6516).
    #[test]
    fn postgres_sink_connections_resolve_per_sink() {
        let mut config = base_app_config();
        config.postgres_sink_connections.insert(
            "postgres_prod_txs".to_string(),
            PostgresSinkConnection {
                host: Some("prod.example.com".to_string()),
                db: Some("prod".to_string()),
                ..Default::default()
            },
        );
        config.postgres_sink_connections.insert(
            "postgres_dev_txs".to_string(),
            PostgresSinkConnection {
                host: Some("dev.example.com".to_string()),
                db: Some("dev".to_string()),
                pass: Some("dev-pass".to_string()),
                ..Default::default()
            },
        );

        let prod = config.postgres_sink_for("postgres_prod_txs");
        let dev = config.postgres_sink_for("postgres_dev_txs");

        assert_eq!(prod.host, "prod.example.com");
        assert_eq!(prod.db, "prod");
        assert_eq!(dev.host, "dev.example.com");
        assert_eq!(dev.db, "dev");
        // Unset fields fall back to the global block, set ones win.
        assert_eq!(prod.pass, config.postgres_sink.pass);
        assert_eq!(dev.pass, "dev-pass");
        // Non-connection knobs are never per-sink.
        assert_eq!(dev.batch_size, config.postgres_sink.batch_size);
    }

    /// A sink with no override keeps the global connection — the behavior of
    /// every pipeline deployed by an agent that does not publish per-sink keys.
    #[test]
    fn sink_without_connection_override_falls_back_to_global() {
        let config = base_app_config();

        let resolved = config.postgres_sink_for("some_sink");
        assert_eq!(resolved.host, config.postgres_sink.host);
        assert_eq!(resolved.db, config.postgres_sink.db);
    }

    /// End-to-end env path: the agent writes
    /// `STREAMLING__POSTGRES_SINK_CONNECTIONS__<SINK>__<FIELD>`, so the config
    /// crate must nest a map of structs two levels deep from those env vars.
    #[test]
    fn postgres_sink_connections_populated_from_env_vars() {
        let _guard = env_guard();

        let vars = [
            (
                "STREAMLING__POSTGRES_SINK_CONNECTIONS__POSTGRES_DEV_TXS__HOST",
                "dev.example.com",
            ),
            (
                "STREAMLING__POSTGRES_SINK_CONNECTIONS__POSTGRES_DEV_TXS__DB",
                "dev",
            ),
            (
                "STREAMLING__POSTGRES_SINK_CONNECTIONS__POSTGRES_PROD_TXS__HOST",
                "prod.example.com",
            ),
        ];
        let previous: Vec<_> = vars
            .iter()
            .map(|(name, _)| (*name, std::env::var(name).ok()))
            .collect();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            for (name, value) in vars {
                std::env::set_var(name, value);
            }
        }

        let result = std::panic::catch_unwind(|| {
            #[derive(serde_derive::Deserialize)]
            struct TestConfig {
                #[serde(default)]
                postgres_sink_connections: HashMap<String, PostgresSinkConnection>,
            }
            Config::builder()
                .add_source(Environment::with_prefix("streamling").separator("__"))
                .build()
                .unwrap()
                .try_deserialize::<TestConfig>()
                .unwrap()
                .postgres_sink_connections
        });

        // SAFETY: see above.
        unsafe {
            for (name, value) in previous {
                match value {
                    Some(v) => std::env::set_var(name, v),
                    None => std::env::remove_var(name),
                }
            }
        }

        let connections = result.expect("test body panicked");
        let dev = connections
            .get("postgres_dev_txs")
            .expect("dev sink connection must be populated from env");
        assert_eq!(dev.host.as_deref(), Some("dev.example.com"));
        assert_eq!(dev.db.as_deref(), Some("dev"));
        assert_eq!(dev.user, None);
        let prod = connections
            .get("postgres_prod_txs")
            .expect("prod sink connection must be populated from env");
        assert_eq!(prod.host.as_deref(), Some("prod.example.com"));
        assert_eq!(prod.db, None);
    }

    /// The embedded defaults are what every pipeline that omits `batch_size`
    /// actually runs with, so pin them: silently reverting to the old
    /// `record_batch_size` fallback (1000) would quietly re-cap backfills.
    #[test]
    fn clickhouse_sink_batch_defaults_come_from_embedded_config() {
        let config = base_app_config();

        assert_eq!(config.clickhouse_sink.batch_size, 100_000);
        assert_eq!(config.clickhouse_sink.batch_flush_interval, "1s");
        assert!(
            humantime::parse_duration(&config.clickhouse_sink.batch_flush_interval).is_ok(),
            "the shipped default must parse as a humantime duration, or every \
             ClickHouse pipeline fails to plan"
        );
        // Flattening the connection must not shadow the connection fields.
        assert_eq!(config.clickhouse_sink.connection.database, "default");
    }

    /// `batch_size` sits behind `#[serde(flatten)]`, and env vars arrive as
    /// strings — the combination is exactly where config-rs coercion tends to
    /// break, so exercise the documented override end to end.
    #[test]
    fn clickhouse_sink_batch_defaults_are_env_overridable() {
        let _guard = env_guard();

        let vars = [
            ("STREAMLING__CLICKHOUSE_SINK__BATCH_SIZE", "250000"),
            ("STREAMLING__CLICKHOUSE_SINK__BATCH_FLUSH_INTERVAL", "500ms"),
        ];
        let previous: Vec<_> = vars
            .iter()
            .map(|(name, _)| (*name, std::env::var(name).ok()))
            .collect();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            for (name, value) in vars {
                std::env::set_var(name, value);
            }
        }

        let result = std::panic::catch_unwind(|| {
            AppConfig::load().expect("embedded defaults plus env overrides must load")
        });

        // SAFETY: see above.
        unsafe {
            for (name, value) in previous {
                match value {
                    Some(v) => std::env::set_var(name, v),
                    None => std::env::remove_var(name),
                }
            }
        }

        let config = result.expect("test body panicked");
        assert_eq!(config.clickhouse_sink.batch_size, 250_000);
        assert_eq!(config.clickhouse_sink.batch_flush_interval, "500ms");
    }

    #[test]
    fn plugin_config_debug_shows_option_names_but_not_values() {
        let config = PluginConfig {
            path: None,
            manifest: None,
            cache_dir: None,
            auto_install: false,
            allowed_sources: None,
            registry: None,
            channel_capacity: 50,
            preprocessor_ids: vec!["enricher".to_string()],
            preprocessor_options: HashMap::from([(
                "enricher".to_string(),
                HashMap::from([("api_key".to_string(), "preprocessor-secret".to_string())]),
            )]),
            side_output_ids: vec!["dlq".to_string()],
            side_output_options: HashMap::from([(
                "dlq".to_string(),
                HashMap::from([("password".to_string(), "side-output-secret".to_string())]),
            )]),
        };

        let logged = format!("{config:?}");

        for secret in ["preprocessor-secret", "side-output-secret"] {
            assert!(!logged.contains(secret), "{secret} leaked: {logged}");
        }
        for name in ["enricher", "api_key", "dlq", "password"] {
            assert!(logged.contains(name), "{name} missing: {logged}");
        }
    }

    /// Preprocessor options are documented as settable per preprocessor id via
    /// env vars; the id and key segments must arrive lowercased and intact.
    #[test]
    fn preprocessor_options_are_env_overridable() {
        let _guard = env_guard();

        const NAME: &str = "STREAMLING__PLUGIN__PREPROCESSOR_OPTIONS__SUBGRAPH_ENTITY_PREPROCESSOR__TOPOLOGY_RESPONSE_TIMEOUT_SECS";
        let previous = std::env::var(NAME).ok();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            std::env::set_var(NAME, "600");
        }

        let result = std::panic::catch_unwind(|| {
            AppConfig::load().expect("embedded defaults plus env overrides must load")
        });

        // SAFETY: see above.
        unsafe {
            match previous {
                Some(v) => std::env::set_var(NAME, v),
                None => std::env::remove_var(NAME),
            }
        }

        let config = result.expect("test body panicked");
        assert_eq!(
            config
                .plugin
                .preprocessor_options
                .get("subgraph_entity_preprocessor")
                .and_then(|options| options.get("topology_response_timeout_secs")),
            Some(&"600".to_string())
        );
    }

    #[test]
    fn external_http_handler_private_destination_guard_defaults_off() {
        let config = base_app_config();
        assert!(!config.external_http_handler.block_private_destinations);
        assert!(
            config
                .external_http_handler
                .allowed_private_hosts
                .is_empty()
        );
    }

    #[test]
    fn external_http_handler_private_destination_guard_env_overridable() {
        let _guard = env_guard();

        let vars = [
            (
                "STREAMLING__EXTERNAL_HTTP_HANDLER__BLOCK_PRIVATE_DESTINATIONS",
                "true",
            ),
            (
                "STREAMLING__EXTERNAL_HTTP_HANDLER__ALLOWED_PRIVATE_HOSTS",
                "a.internal, b.internal",
            ),
        ];
        let previous: Vec<_> = vars
            .iter()
            .map(|(name, _)| (*name, std::env::var(name).ok()))
            .collect();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            for (name, value) in vars {
                std::env::set_var(name, value);
            }
        }

        let result = std::panic::catch_unwind(|| {
            AppConfig::load().expect("embedded defaults plus env overrides must load")
        });

        // SAFETY: see above.
        unsafe {
            for (name, value) in previous {
                match value {
                    Some(v) => std::env::set_var(name, v),
                    None => std::env::remove_var(name),
                }
            }
        }

        let config = result.expect("test body panicked");
        assert!(config.external_http_handler.block_private_destinations);
        assert_eq!(
            config.external_http_handler.allowed_private_hosts,
            vec!["a.internal", "b.internal"]
        );
    }

    /// A typo in the interval env var must fail startup, not survive until the
    /// first ClickHouse sink is planned (which for a job-mode backfill can be
    /// minutes of source setup later).
    #[test]
    fn clickhouse_sink_rejects_unparseable_batch_flush_interval_at_load() {
        let _guard = env_guard();

        let name = "STREAMLING__CLICKHOUSE_SINK__BATCH_FLUSH_INTERVAL";
        let previous = std::env::var(name).ok();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            std::env::set_var(name, "1 fortnight");
        }

        let result = std::panic::catch_unwind(AppConfig::load);

        // SAFETY: see above.
        unsafe {
            match previous {
                Some(v) => std::env::set_var(name, v),
                None => std::env::remove_var(name),
            }
        }

        let err = result
            .expect("test body panicked")
            .expect_err("an unparseable batch_flush_interval must fail the load");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("batch_flush_interval") && rendered.contains("1 fortnight"),
            "the error must name the field and the offending value, got: {rendered}"
        );
    }

    /// Loads the config with `name` set to `value`, restoring it afterwards.
    fn load_with_env(name: &str, value: &str) -> anyhow::Result<AppConfig> {
        let _guard = env_guard();
        let previous = std::env::var(name).ok();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            std::env::set_var(name, value);
        }

        let result = std::panic::catch_unwind(AppConfig::load);

        // SAFETY: see above.
        unsafe {
            match previous {
                Some(v) => std::env::set_var(name, v),
                None => std::env::remove_var(name),
            }
        }

        result.expect("test body panicked")
    }

    const WINDOW_GC_INTERVAL_VAR: &str = "STREAMLING__TABLE__WINDOW_GC_INTERVAL";

    #[test]
    fn table_window_gc_interval_defaults_to_a_second_and_is_env_overridable() {
        assert_eq!(
            base_app_config().table.window_gc_interval,
            Duration::from_secs(1)
        );
        let config = load_with_env(WINDOW_GC_INTERVAL_VAR, "250ms")
            .expect("embedded defaults plus env overrides must load");
        assert_eq!(config.table.window_gc_interval, Duration::from_millis(250));
    }

    #[test]
    fn table_window_gc_interval_rejects_unparseable_and_zero_durations_at_load() {
        for value in ["1 fortnight", "0s"] {
            let err = load_with_env(WINDOW_GC_INTERVAL_VAR, value)
                .expect_err("an invalid window_gc_interval must fail the load");
            let rendered = format!("{err:#}");
            assert!(
                rendered.contains("table.window_gc_interval must be a positive duration")
                    && rendered.contains(value),
                "the error must name the field and the offending value, got: {rendered}"
            );
        }
    }

    /// Above `i32::MAX` a merged batch overflows Arrow's i32 offsets at flush.
    #[test]
    fn rejects_max_batch_bytes_past_i32_offsets_at_load() {
        let err = load_with_env("STREAMLING__MAX_BATCH_BYTES", "2147483648")
            .expect_err("a max_batch_bytes past i32::MAX must fail the load");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("max_batch_bytes") && rendered.contains("2147483648"),
            "the error must name the field and the offending value, got: {rendered}"
        );
    }

    /// A zero sample reads no paths, so a Hive-partitioned source would silently
    /// lose its partition columns.
    #[test]
    fn file_source_rejects_zero_partition_sample_size_at_load() {
        let _guard = env_guard();

        let name = "STREAMLING__FILE_SOURCE__PARTITION_SAMPLE_SIZE";
        let previous = std::env::var(name).ok();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            std::env::set_var(name, "0");
        }

        let result = std::panic::catch_unwind(AppConfig::load);

        // SAFETY: see above.
        unsafe {
            match previous {
                Some(v) => std::env::set_var(name, v),
                None => std::env::remove_var(name),
            }
        }

        let err = result
            .expect("test body panicked")
            .expect_err("a zero partition_sample_size must fail the load");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("partition_sample_size"),
            "the error must name the field, got: {rendered}"
        );
    }

    /// Verifies the full path: STREAMLING__HTTP_SECRET_HEADER__* and STREAMLING__HTTP_SECRET_VALUE__* env
    /// vars are picked up by the Environment source and land in the respective HashMaps under
    /// lowercased, normalized keys.
    #[test]
    fn test_secret_hashmap_populated_from_env_vars() {
        #[derive(serde_derive::Deserialize)]
        struct TestConfig {
            #[serde(default)]
            http_secret_header: HashMap<String, String>,
            #[serde(default)]
            http_secret_value: HashMap<String, String>,
        }

        // Serialize env-var tests to prevent concurrent mutation of the process environment.
        let _guard = env_guard();

        // Save existing values so cleanup is correct even if they were already set.
        let prev_header = std::env::var("STREAMLING__HTTP_SECRET_HEADER__MY_TOKEN").ok();
        let prev_value = std::env::var("STREAMLING__HTTP_SECRET_VALUE__MY_TOKEN").ok();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            std::env::set_var("STREAMLING__HTTP_SECRET_HEADER__MY_TOKEN", "Authorization");
            std::env::set_var("STREAMLING__HTTP_SECRET_VALUE__MY_TOKEN", "Bearer abc123");
        }

        let result = std::panic::catch_unwind(|| {
            let config = Config::builder()
                .add_source(Environment::with_prefix("streamling").separator("__"))
                .build()
                .unwrap();
            config.try_deserialize::<TestConfig>().unwrap()
        });

        // Restore previous state regardless of success or failure.
        // SAFETY: see above.
        unsafe {
            match prev_header {
                Some(v) => std::env::set_var("STREAMLING__HTTP_SECRET_HEADER__MY_TOKEN", v),
                None => std::env::remove_var("STREAMLING__HTTP_SECRET_HEADER__MY_TOKEN"),
            }
            match prev_value {
                Some(v) => std::env::set_var("STREAMLING__HTTP_SECRET_VALUE__MY_TOKEN", v),
                None => std::env::remove_var("STREAMLING__HTTP_SECRET_VALUE__MY_TOKEN"),
            }
        }

        let test = result.expect("test body panicked");
        assert_eq!(
            test.http_secret_header.get("my_token"),
            Some(&"Authorization".to_string())
        );
        assert_eq!(
            test.http_secret_value.get("my_token"),
            Some(&"Bearer abc123".to_string())
        );
    }

    #[test]
    fn deserialize_string_list_accepts_yaml_list() {
        let yaml = "preprocessor_ids:\n  - a\n  - b\n  - c\nchannel_capacity: 10\n";
        let plugin: PluginConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(plugin.preprocessor_ids, vec!["a", "b", "c"]);
    }

    #[test]
    fn deserialize_string_list_accepts_comma_separated_string() {
        let yaml = "preprocessor_ids: \"a, b ,c\"\nchannel_capacity: 10\n";
        let plugin: PluginConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(plugin.preprocessor_ids, vec!["a", "b", "c"]);
    }

    #[test]
    fn deserialize_string_list_treats_empty_string_as_empty_list() {
        let yaml = "preprocessor_ids: \"\"\nchannel_capacity: 10\n";
        let plugin: PluginConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(plugin.preprocessor_ids.is_empty());
    }

    #[test]
    fn deserialize_optional_string_list_distinguishes_unset_empty_and_populated() {
        let omitted: PluginConfig = serde_yaml::from_str("{}\n").unwrap();
        assert_eq!(omitted.allowed_sources, None);

        let null_val: PluginConfig = serde_yaml::from_str("allowed_sources: null\n").unwrap();
        assert_eq!(null_val.allowed_sources, None);

        let empty_list: PluginConfig = serde_yaml::from_str("allowed_sources: []\n").unwrap();
        assert_eq!(empty_list.allowed_sources, Some(Vec::new()));

        let empty_str: PluginConfig = serde_yaml::from_str("allowed_sources: \"\"\n").unwrap();
        assert_eq!(empty_str.allowed_sources, Some(Vec::new()));

        let comma_str: PluginConfig =
            serde_yaml::from_str("allowed_sources: \"@streamling/*, @acme/foo\"\n").unwrap();
        assert_eq!(
            comma_str.allowed_sources,
            Some(vec!["@streamling/*".to_string(), "@acme/foo".to_string()])
        );

        let yaml_list: PluginConfig =
            serde_yaml::from_str("allowed_sources:\n  - \"@streamling/*\"\n  - \"foo\"\n").unwrap();
        assert_eq!(
            yaml_list.allowed_sources,
            Some(vec!["@streamling/*".to_string(), "foo".to_string()])
        );
    }

    #[test]
    fn plugin_manifest_fields_are_env_overridable() {
        let _guard = env_guard();

        let vars = [
            ("STREAMLING__PLUGIN__MANIFEST", "./custom-plugins.yaml"),
            ("STREAMLING__PLUGIN__CACHE_DIR", "/var/cache/plugins"),
            ("STREAMLING__PLUGIN__AUTO_INSTALL", "true"),
            ("STREAMLING__PLUGIN__ALLOWED_SOURCES", ""),
            ("STREAMLING__PLUGIN__REGISTRY", "https://npm.example.org"),
        ];
        let previous: Vec<_> = vars
            .iter()
            .map(|(k, _)| (*k, std::env::var(k).ok()))
            .collect();

        // SAFETY: we hold ENV_LOCK, serializing all env-var mutation in this test module.
        unsafe {
            for (k, v) in vars {
                std::env::set_var(k, v);
            }
        }

        let result = std::panic::catch_unwind(|| {
            AppConfig::load().expect("embedded defaults plus env overrides must load")
        });

        // SAFETY: see above.
        unsafe {
            for (k, prev) in previous {
                match prev {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }

        let config = result.expect("test body panicked");
        assert_eq!(
            config.plugin.manifest.as_deref(),
            Some("./custom-plugins.yaml")
        );
        assert_eq!(
            config.plugin.cache_dir.as_deref(),
            Some("/var/cache/plugins")
        );
        assert!(config.plugin.auto_install);
        assert_eq!(config.plugin.allowed_sources, Some(Vec::new()));
        assert_eq!(
            config.plugin.registry.as_deref(),
            Some("https://npm.example.org")
        );
    }

    fn clickhouse_yaml(extra: &str) -> String {
        format!(
            r#"
url: "http://localhost:8123"
database: "default"
user: "default"
password: ""
{}
"#,
            extra
        )
    }

    #[test]
    fn clickhouse_compression_accepts_all_codecs() {
        for (s, expected) in [
            ("none", ClickHouseCompression::None),
            ("gzip", ClickHouseCompression::Gzip),
            ("zstd", ClickHouseCompression::Zstd),
            ("lz4", ClickHouseCompression::Lz4),
        ] {
            let cfg: ClickHouseConfig =
                serde_yaml::from_str(&clickhouse_yaml(&format!(r#"compression: "{}""#, s)))
                    .unwrap();
            assert_eq!(cfg.compression, expected, "input: {s:?}");
        }
    }

    #[test]
    fn clickhouse_compression_is_case_insensitive_for_env_var_compat() {
        // Env-var overrides arrive as strings; accept common casings/whitespace.
        for (s, expected) in [
            ("none", ClickHouseCompression::None),
            ("NONE", ClickHouseCompression::None),
            (" None ", ClickHouseCompression::None),
            ("gzip", ClickHouseCompression::Gzip),
            ("GZIP", ClickHouseCompression::Gzip),
            ("zstd", ClickHouseCompression::Zstd),
            ("ZSTD", ClickHouseCompression::Zstd),
            ("lz4", ClickHouseCompression::Lz4),
            ("LZ4", ClickHouseCompression::Lz4),
        ] {
            let cfg: ClickHouseConfig =
                serde_yaml::from_str(&clickhouse_yaml(&format!(r#"compression: "{}""#, s)))
                    .unwrap();
            assert_eq!(cfg.compression, expected, "input: {s:?}");
        }
    }

    #[test]
    fn clickhouse_compression_defaults_to_zstd_when_omitted() {
        let cfg: ClickHouseConfig = serde_yaml::from_str(&clickhouse_yaml("")).unwrap();
        assert_eq!(cfg.compression, ClickHouseCompression::Zstd);
    }

    #[test]
    fn clickhouse_compression_rejects_unknown_method() {
        let err =
            serde_yaml::from_str::<ClickHouseConfig>(&clickhouse_yaml(r#"compression: "brotli""#))
                .unwrap_err();
        assert!(
            err.to_string()
                .contains("expected `none`, `gzip`, `zstd`, or `lz4`"),
            "unexpected error: {err}"
        );
    }

    // ------- ColumnDirective YAML parsing -------

    #[test]
    fn parse_clickhouse_config_with_column_directives() {
        let yaml = r#"
url: http://localhost:8123
database: analytics
user: default
password: ""
columns:
  - name: amount
    coerce_to: string
  - name: id
"#;
        let cfg: ClickHouseConfig = serde_yaml::from_str(yaml).unwrap();
        let cols = cfg.columns.expect("columns parsed");
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "amount");
        assert_eq!(cols[0].coerce_to, Some(CoercionTarget::String));
        assert!(cols[0].coerces_to_string());
        assert_eq!(cols[1].name, "id");
        assert_eq!(cols[1].coerce_to, None);
        assert!(!cols[1].coerces_to_string());
    }

    #[test]
    fn parse_clickhouse_columns_from_json_string() {
        // Env-var shape: a JSON-encoded list-of-directives string.
        // Mirrors `STREAMLING__CLICKHOUSE_SINK__COLUMNS='[...]'`.
        let yaml = r#"
url: http://localhost:8123
database: analytics
user: default
password: ""
columns: '[{"name":"amount","coerce_to":"string"},{"name":"id"}]'
"#;
        let cfg: ClickHouseConfig = serde_yaml::from_str(yaml).unwrap();
        let cols = cfg.columns.expect("columns parsed from JSON string");
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "amount");
        assert!(cols[0].coerces_to_string());
        assert_eq!(cols[1].name, "id");
        assert!(!cols[1].coerces_to_string());
    }

    #[test]
    fn parse_clickhouse_columns_empty_string_is_none() {
        let yaml = r#"
url: http://localhost:8123
database: analytics
user: default
password: ""
columns: ""
"#;
        let cfg: ClickHouseConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.columns.is_none());
    }

    #[test]
    fn parse_clickhouse_columns_invalid_json_fails() {
        let yaml = r#"
url: http://localhost:8123
database: analytics
user: default
password: ""
columns: "not json"
"#;
        let err = serde_yaml::from_str::<ClickHouseConfig>(yaml).unwrap_err();
        assert!(
            err.to_string().contains("JSON"),
            "error should mention JSON parsing: {}",
            err
        );
    }

    #[test]
    fn parse_clickhouse_config_without_columns_is_optional() {
        let yaml = r#"
url: http://localhost:8123
database: analytics
user: default
password: ""
"#;
        let cfg: ClickHouseConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.columns.is_none());
    }

    #[test]
    fn column_directive_rejects_unknown_keys() {
        // CONN-002 in AGENTS.md: sink configs use deny_unknown_fields so
        // typos surface at config load.
        let yaml = r#"
name: amount
coerce_to: string
extra_typo: oops
"#;
        let err = serde_yaml::from_str::<ColumnDirective>(yaml).unwrap_err();
        assert!(format!("{}", err).contains("extra_typo"));
    }

    #[test]
    fn column_directive_rejects_unknown_coerce_to_value() {
        let yaml = r#"
name: amount
coerce_to: bigint_truncated
"#;
        // `bigint_truncated` is not in the CoercionTarget enum (only
        // `string` exists). The parser should reject it.
        let err = serde_yaml::from_str::<ColumnDirective>(yaml).unwrap_err();
        assert!(
            format!("{}", err).contains("bigint_truncated")
                || format!("{}", err).contains("variant"),
            "expected error to mention the rejected variant; got: {}",
            err,
        );
    }

    #[test]
    fn clickhouse_compression_rejects_bool() {
        // Only the strings `"none"` / `"gzip"` / `"zstd"` / `"lz4"` are
        // accepted. serde_yaml coerces bool to its string form on the string
        // visitor, so the failure path is the same "unknown compression"
        // branch — the point is that the bool form is not a valid codec.
        for bad in ["compression: false", "compression: true"] {
            let err = serde_yaml::from_str::<ClickHouseConfig>(&clickhouse_yaml(bad)).unwrap_err();
            assert!(
                err.to_string()
                    .contains("expected `none`, `gzip`, `zstd`, or `lz4`"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[test]
    fn kafka_compression_parses_known_codecs() {
        // Covers all three codecs plus case/whitespace normalization, since
        // env-var overrides arrive as strings.
        for (s, expected) in [
            ("none", KafkaCompression::None),
            ("gzip", KafkaCompression::Gzip),
            ("lz4", KafkaCompression::Lz4),
            ("NONE", KafkaCompression::None),
            (" Gzip ", KafkaCompression::Gzip),
            ("LZ4", KafkaCompression::Lz4),
        ] {
            let value: KafkaCompression =
                serde_yaml::from_str(&format!(r#""{}""#, s)).expect("should parse");
            assert_eq!(value, expected, "input: {s:?}");
        }
    }

    #[test]
    fn kafka_compression_defaults_to_lz4() {
        // Preserves the historical hardcoded producer default.
        assert_eq!(KafkaCompression::default(), KafkaCompression::Lz4);
    }

    #[test]
    fn kafka_compression_rejects_unknown_codec() {
        // snappy/zstd are intentionally not exposed yet, so they must be rejected
        // rather than silently misconfiguring the producer.
        for bad in ["snappy", "zstd", "brotli"] {
            let err = serde_yaml::from_str::<KafkaCompression>(&format!(r#""{}""#, bad))
                .expect_err("should reject");
            assert!(
                err.to_string()
                    .contains("expected `none`, `gzip`, or `lz4`"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[test]
    fn kafka_compression_as_str_matches_librdkafka_values() {
        assert_eq!(KafkaCompression::None.as_str(), "none");
        assert_eq!(KafkaCompression::Gzip.as_str(), "gzip");
        assert_eq!(KafkaCompression::Lz4.as_str(), "lz4");
    }

    #[test]
    fn clickhouse_compression_level_defaults_to_6() {
        let cfg: ClickHouseConfig = serde_yaml::from_str(&clickhouse_yaml("")).unwrap();
        assert_eq!(cfg.compression_level.as_u32(), 6);
    }

    #[test]
    fn clickhouse_compression_level_accepts_valid_range() {
        for level in 0..=9 {
            let cfg: ClickHouseConfig =
                serde_yaml::from_str(&clickhouse_yaml(&format!("compression_level: {}", level)))
                    .unwrap();
            assert_eq!(cfg.compression_level.as_u32(), level);
        }
    }

    #[test]
    fn clickhouse_compression_level_rejects_out_of_range() {
        let err =
            serde_yaml::from_str::<ClickHouseConfig>(&clickhouse_yaml("compression_level: 10"))
                .unwrap_err();
        assert!(
            err.to_string().contains("compression_level must be"),
            "unexpected error: {err}"
        );
    }

    /// The embedded baseline must let the binary boot with no external file on disk.
    #[test]
    fn embedded_config_loads_without_external_file() {
        let _guard = env_guard();

        let config = AppConfig::load().expect("embedded config must load");
        assert_eq!(config.application_id, "local_app_v1");

        // A missing external override file is ignored, not an error.
        let config = AppConfig::load_from_path("definitely-not-a-real-config-file")
            .expect("missing external file must be ignored");
        assert_eq!(config.application_id, "local_app_v1");
    }

    /// An external file layers on top of the embedded baseline (file > embedded).
    #[test]
    fn external_file_overrides_embedded() {
        let _guard = env_guard();

        let base = std::env::temp_dir().join("streamling_test_override_embedded");
        let yaml_path = base.with_extension("yaml");
        std::fs::write(&yaml_path, "application_id: \"from_file\"\n").unwrap();

        let config = AppConfig::load_from_path(base.to_str().unwrap())
            .expect("config with external override must load");
        std::fs::remove_file(&yaml_path).ok();

        // Overridden key wins; unspecified keys still come from the embedded baseline.
        assert_eq!(config.application_id, "from_file");
        assert_eq!(config.checkpoint_interval_sec, 5);
        assert_eq!(config.checkpoint_timeout_sec, 300);
    }

    /// Environment variables win over both the external file and the embedded baseline
    /// (env > file > embedded).
    #[test]
    fn env_var_overrides_file_and_embedded() {
        let _guard = env_guard();

        let base = env::temp_dir().join("streamling_test_env_over_file");
        let yaml_path = base.with_extension("yaml");
        std::fs::write(&yaml_path, "application_id: \"from_file\"\n").unwrap();

        let prev = env::var("STREAMLING__APPLICATION_ID").ok();
        // SAFETY: we hold ENV_LOCK, serializing env mutation across the test module.
        unsafe {
            env::set_var("STREAMLING__APPLICATION_ID", "from_env");
        }

        let path = base.to_str().unwrap().to_string();
        let result = std::panic::catch_unwind(move || {
            AppConfig::load_from_path(&path).expect("config with env + file override must load")
        });

        // Restore the environment regardless of the outcome.
        // SAFETY: see above.
        unsafe {
            match prev {
                Some(v) => env::set_var("STREAMLING__APPLICATION_ID", v),
                None => env::remove_var("STREAMLING__APPLICATION_ID"),
            }
        }
        std::fs::remove_file(&yaml_path).ok();

        let config = result.expect("test body panicked");
        assert_eq!(config.application_id, "from_env");
    }

    #[test]
    fn test_client_statement_timeout_is_double_the_server_timeout() {
        let config = PostgresSinkConfig {
            statement_timeout_secs: 60,
            ..Default::default()
        };
        assert_eq!(
            config.client_statement_timeout(),
            Some(std::time::Duration::from_secs(120))
        );
    }

    #[test]
    fn test_client_statement_timeout_disabled_when_server_timeout_disabled() {
        let config = PostgresSinkConfig {
            statement_timeout_secs: 0,
            ..Default::default()
        };
        assert_eq!(config.client_statement_timeout(), None);
    }

    #[test]
    fn test_client_statement_timeout_saturates_on_huge_values() {
        let config = PostgresSinkConfig {
            statement_timeout_secs: u64::MAX,
            ..Default::default()
        };
        assert_eq!(
            config.client_statement_timeout(),
            Some(std::time::Duration::from_secs(u64::MAX))
        );
    }

    #[test]
    fn column_directive_find_by_name() {
        let directives = vec![
            ColumnDirective {
                name: "amount".to_string(),
                coerce_to: Some(CoercionTarget::String),
            },
            ColumnDirective {
                name: "id".to_string(),
                coerce_to: None,
            },
        ];
        assert!(ColumnDirective::find(Some(&directives), "amount").is_some());
        assert!(ColumnDirective::find(Some(&directives), "id").is_some());
        assert!(ColumnDirective::find(Some(&directives), "missing").is_none());
        assert!(ColumnDirective::find(None, "amount").is_none());
    }

    #[test]
    fn table_backend_type_accepts_in_memory_spellings() {
        for spelling in ["in_memory", "InMemory", "inmemory", "In-Memory"] {
            let parsed: TableBackendType = serde_yaml::from_str(spelling).unwrap();
            assert_eq!(parsed, TableBackendType::InMemory, "{spelling}");
        }
    }

    #[test]
    fn table_backend_type_takes_any_other_id_as_a_plugins() {
        let parsed: TableBackendType = serde_yaml::from_str("postgres").unwrap();
        assert_eq!(parsed, TableBackendType::Plugin("postgres".to_string()));
        assert!(serde_yaml::from_str::<TableBackendType>("''").is_err());
    }

    #[test]
    fn table_backends_default_to_none_and_are_env_overridable() {
        assert!(base_app_config().table.backends.is_empty());
        let config = load_with_env("STREAMLING__TABLE__BACKENDS__POSTGRES__PASSWORD", "secret")
            .expect("embedded defaults plus env overrides must load");
        assert_eq!(
            config.table.backends["postgres"].get("password"),
            Some(&"secret".to_string())
        );
    }
}
