//! What produced the rows that a durable table backend stores: the backend
//! refuses rows of another definition, because a restart continues them.
//!
//! It covers what decides the content of the stored rows, and nothing else, so
//! that tuning a pipeline, rotating a credential or adding a sink doesn't cost
//! a replay. A new field of a source fails to compile here until it is on one
//! of the two sides.

use crate::topology_sort::lookup_tables;
use datafusion::common::Result;
use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use streamling_common::error::ResultExt;
use streamling_config::TableBackendType;
use streamling_core::sql_parse::{canonical_expr, canonical_sql, referenced_tables};
use streamling_core::topology::{
    ClickhouseSource, FileSource, FileSourceMode, HybridBoundedSource, HybridSource,
    HybridUnboundedSource, KafkaSource, PipelineTopology, PluginSource, PluginTransform, Sink,
    Source, SqlTransform, TableAggTransform, TableTransform, Transform,
};
use url::Url;

/// Increase it when the same pipeline gets another definition.
const VERSION: u32 = 1;

/// The names of plugin options that are only about speed. A name counts
/// if it ends in one of these, before an optional unit such as `_ms`.
const TUNING_OPTIONS: [&str; 14] = [
    "batch_size",
    "page_size",
    "buffer_size",
    "buffered_items",
    "blocks_per_batch",
    "concurrency",
    "parallelism",
    "timeout",
    "retries",
    "backoff",
    "poll_interval",
    "polling_interval",
    "flush_interval",
    "batch_interval",
];
const UNITS: [&str; 5] = ["_ms", "_millis", "_sec", "_secs", "_seconds"];

/// The names of plugin source options that hold credentials. A name counts if
/// it ends in one of these.
const SECRET_OPTIONS: [&str; 13] = [
    "password",
    "passwd",
    "secret",
    "secrets",
    "credentials",
    "api_key",
    "access_key",
    "access_key_id",
    "secret_key",
    "private_key",
    "api_token",
    "auth_token",
    "access_token",
];

#[derive(Serialize)]
struct Definition {
    version: u32,
    sources: BTreeMap<String, Value>,
    transforms: BTreeMap<String, Value>,
}

/// The definition of the tables on a plugin's backend: JSON with their SQL and
/// aggregates, and every source and transform whose rows reach them.
pub(crate) fn table_definition(topology: &PipelineTopology) -> Result<String> {
    let stored = |table: &String| {
        matches!(
            topology.transforms.get(table),
            Some(Transform::table(TableTransform {
                backend_type: TableBackendType::Plugin(_),
                ..
            }))
        )
    };
    let tables = topology.transforms.keys().filter(|name| stored(name));
    let mut nodes = with_upstream(topology, tables.cloned());
    for (name, transform) in &topology.transforms {
        if let Transform::table_agg(TableAggTransform { sql, .. }) = transform
            && references(topology, sql, false).iter().any(stored)
        {
            nodes.insert(name.clone());
        }
    }

    let mut definition = Definition {
        version: VERSION,
        sources: BTreeMap::new(),
        transforms: BTreeMap::new(),
    };
    for (name, source) in &topology.sources {
        if nodes.contains(name) {
            definition
                .sources
                .insert(name.clone(), source_definition(source)?);
        }
    }
    for (name, transform) in &topology.transforms {
        if nodes.contains(name) {
            let transform = transform_definition(transform)
                .streamling_with_context(|| format!("transform '{name}'"))?;
            definition
                .transforms
                .extend(transform.map(|transform| (name.clone(), transform)));
        }
    }
    Ok(serde_json::to_string(&definition)
        .streamling_context("failed to encode the table definition")?)
}

/// The sources whose rows reach a table.
pub(crate) fn sources_of_tables(topology: &PipelineTopology) -> HashSet<String> {
    let tables = topology
        .transforms
        .iter()
        .filter(|(_, transform)| matches!(transform, Transform::table(_)))
        .map(|(name, _)| name.clone());
    sources_of(topology, tables)
}

/// The sources whose rows reach a `postgres_aggregate` sink.
pub(crate) fn sources_of_aggregates(topology: &PipelineTopology) -> HashSet<String> {
    let inputs = topology.sinks.values().filter_map(|sink| match sink {
        Sink::postgres_aggregate(sink) => Some(sink.from.clone()),
        _ => None,
    });
    sources_of(topology, inputs)
}

fn sources_of(topology: &PipelineTopology, nodes: impl Iterator<Item = String>) -> HashSet<String> {
    let mut nodes = with_upstream(topology, nodes);
    nodes.retain(|node| topology.sources.contains_key(node));
    nodes
}

/// `nodes`, and everything they read, directly or not.
fn with_upstream(
    topology: &PipelineTopology,
    nodes: impl Iterator<Item = String>,
) -> HashSet<String> {
    let mut pending: Vec<String> = nodes.collect();
    let mut seen = HashSet::new();
    while let Some(node) = pending.pop() {
        match topology.transforms.get(&node) {
            _ if seen.contains(&node) => continue,
            Some(Transform::sql(SqlTransform {
                sql,
                preserve_identifier_case,
                ..
            })) => pending.extend(references(topology, sql, *preserve_identifier_case)),
            Some(
                Transform::table(TableTransform { sql, .. })
                | Transform::table_agg(TableAggTransform { sql, .. }),
            ) => pending.extend(references(topology, sql, false)),
            Some(Transform::handler(handler)) => pending.push(handler.from.clone()),
            Some(Transform::script(script)) => pending.push(script.from.clone()),
            Some(Transform::plugin(plugin)) => pending.push(plugin.from.clone()),
            Some(Transform::dynamic_table(_)) | None => {}
        }
        seen.insert(node);
    }
    seen
}

/// The nodes that `sql` reads, by `FROM` or by a lookup. All of them if it
/// can't be told.
fn references(
    topology: &PipelineTopology,
    sql: &str,
    preserve_identifier_case: bool,
) -> Vec<String> {
    let nodes = || topology.sources.keys().chain(topology.transforms.keys());
    let Ok(tables) = referenced_tables(sql, preserve_identifier_case) else {
        return nodes().cloned().collect();
    };
    let looked_up = lookup_tables(sql);
    nodes()
        .filter(|node| {
            tables.iter().any(|table| table.eq_ignore_ascii_case(node))
                || looked_up.contains(&node.to_lowercase())
        })
        .cloned()
        .collect()
}

/// An object of `kind` with the `fields` that are set. An unset one is left
/// out, so an option added to a source later doesn't change the definition of
/// the pipelines that don't set it.
fn node(kind: &str, fields: impl IntoIterator<Item = (&'static str, Option<Value>)>) -> Value {
    let mut node = Map::from_iter([("type".to_string(), json!(kind))]);
    for (name, value) in fields {
        node.extend(value.map(|value| (name.to_string(), value)));
    }
    let mut node = Value::Object(node);
    node.sort_all_objects();
    node
}

fn text(value: &Option<String>) -> Option<Value> {
    value.as_ref().map(|value| json!(value))
}

fn key(primary_key: &str) -> Value {
    let columns: Vec<&str> = primary_key.split(',').map(str::trim).collect();
    json!(columns.join(","))
}

/// A source's filter. Its identifiers keep their case, which matters to some
/// sources, and so may a dialect that this parser doesn't read.
fn filter(filter: &Option<String>) -> Option<Value> {
    let filter = filter.as_ref()?;
    Some(json!(
        canonical_expr(filter, true).unwrap_or_else(|_| filter.clone())
    ))
}

fn source_definition(source: &Source) -> Result<Value> {
    Ok(match source {
        Source::kafka(source) => {
            let KafkaSource {
                topic,
                starting_offsets,
                include_metadata,
                filter: predicate,
                primary_key,
                data_format,
                schema,
                parallelism: _,
                telemetry: _,
                batch_size: _,
                batch_flush_interval: _,
                // These let the source read messages that would fail it, so no
                // stored row depends on them.
                validate_writer_schema_ordering: _,
                schema_id_overrides: _,
                skip_schema_resolution: _,
                skip_schema_resolution_for_reader_schema_ids: _,
            } = source;
            node(
                "kafka",
                [
                    ("topic", Some(json!(topic))),
                    ("starting_offsets", text(starting_offsets)),
                    ("include_metadata", include_metadata.map(Value::from)),
                    ("filter", filter(predicate)),
                    ("primary_key", primary_key.as_deref().map(key)),
                    ("data_format", text(data_format)),
                    ("schema", schema.as_ref().map(|schema| json!(schema))),
                ],
            )
        }
        Source::clickhouse(source) => {
            let ClickhouseSource {
                table_name,
                filter: predicate,
                start_at,
                columns,
                primary_key,
                telemetry: _,
            } = source;
            node(
                "clickhouse",
                [
                    ("table_name", Some(json!(table_name))),
                    ("filter", filter(predicate)),
                    ("start_at", text(start_at)),
                    ("columns", text(columns)),
                    ("primary_key", primary_key.as_deref().map(key)),
                ],
            )
        }
        Source::hybrid(source) => {
            let HybridSource {
                bounded_sources,
                unbounded_source,
                offset_table,
                primary_key,
                telemetry: _,
            } = source;
            let bounded = bounded_sources.iter().map(|source| {
                let HybridBoundedSource {
                    source_type,
                    table_name,
                    columns,
                    filter: predicate,
                    start_at,
                } = source;
                node(
                    source_type,
                    [
                        ("table_name", Some(json!(table_name))),
                        ("columns", text(columns)),
                        ("filter", filter(predicate)),
                        ("start_at", text(start_at)),
                    ],
                )
            });
            let HybridUnboundedSource {
                source_type,
                topic,
                filter: predicate,
                start_at,
                validate_writer_schema_ordering: _,
                schema_id_overrides: _,
                skip_schema_resolution: _,
                skip_schema_resolution_for_reader_schema_ids: _,
            } = unbounded_source;
            let unbounded = node(
                source_type,
                [
                    ("topic", Some(json!(topic))),
                    ("filter", filter(predicate)),
                    ("start_at", text(start_at)),
                ],
            );
            node(
                "hybrid",
                [
                    ("bounded_sources", Some(bounded.collect())),
                    ("unbounded_source", Some(unbounded)),
                    (
                        "offset_table",
                        offset_table.as_ref().map(|table| json!(table)),
                    ),
                    ("primary_key", primary_key.as_deref().map(key)),
                ],
            )
        }
        Source::file(source) => {
            let FileSource {
                path,
                format,
                mode,
                primary_key,
                parallelism: _,
                telemetry: _,
            } = source;
            // Each mode saves its own position.
            let mode = match mode {
                FileSourceMode::Bounded => "bounded",
                FileSourceMode::Continuous { poll_interval: _ } => "continuous",
            };
            node(
                "file",
                [
                    ("path", Some(json!(path))),
                    ("format", Some(json!(format))),
                    ("mode", Some(json!(mode))),
                    ("primary_key", primary_key.as_deref().map(key)),
                ],
            )
        }
        Source::plugin(source) => {
            let PluginSource {
                r#type,
                options,
                primary_key,
                parallelism: _,
                telemetry: _,
            } = source;
            node(
                r#type,
                [
                    ("options", plugin_options(options)?),
                    ("primary_key", primary_key.as_deref().map(key)),
                ],
            )
        }
    })
}

fn plugin_options(options: &impl Serialize) -> Result<Option<Value>> {
    let mut options = serde_json::to_value(options)
        .streamling_context("failed to encode the options of a plugin")?;
    options.sort_all_objects();
    retain_identity(&mut options);
    if let Value::Object(options) = &mut options {
        options.values_mut().for_each(hide);
    }
    Ok(options.is_object().then_some(options))
}

/// Drops the options that are clearly tuning or a credential, at any depth, and
/// what can be a credential in a URL.
fn retain_identity(options: &mut Value) {
    match options {
        Value::Object(options) => {
            options.retain(|name, _| !is_tuning(name) && !is_secret(name));
            options.values_mut().for_each(retain_identity);
        }
        Value::Array(options) => options.iter_mut().for_each(retain_identity),
        Value::String(option) => *option = without_url_keys(option),
        _ => {}
    }
}

/// A path segment of this length can be an API key.
const URL_KEY_LENGTH: usize = 16;

/// Leaves scheme, host and short path segments of the web URLs in `option`, one
/// or a list with commas. The rest can have a key, and a new key doesn't make
/// another source.
fn without_url_keys(option: &str) -> String {
    let keyless = |part: &str| match Url::parse(part.trim()) {
        Ok(url) if matches!(url.scheme(), "http" | "https" | "ws" | "wss") => {
            let mut keyless = url.origin().ascii_serialization();
            for segment in url.path().split('/') {
                if !segment.is_empty() && segment.len() < URL_KEY_LENGTH {
                    keyless = keyless + "/" + segment;
                }
            }
            keyless
        }
        _ => part.to_owned(),
    };
    option.split(',').map(keyless).collect::<Vec<_>>().join(",")
}

fn is_tuning(option: &str) -> bool {
    let name = option.to_lowercase();
    let name = UNITS
        .iter()
        .find_map(|unit| name.strip_suffix(unit))
        .unwrap_or(&name);
    TUNING_OPTIONS.iter().any(|option| name.ends_with(option))
}

fn is_secret(option: &str) -> bool {
    let name = option.to_lowercase();
    SECRET_OPTIONS.iter().any(|option| name.ends_with(option))
}

/// Replaces the value of a plugin's option, which can hold a credential under
/// any name. Numbers and booleans stay
/// readable. Plugins get every value as a string, so `1` and `"1"` are equal.
fn hide(value: &mut Value) {
    let text = match &*value {
        Value::String(text) => text.clone(),
        value => value.to_string(),
    };
    *value = if text.parse::<bool>().is_ok() || text.parse::<i64>().is_ok() {
        json!(text)
    } else {
        json!(format!("sha256:{:x}", Sha256::digest(text)))
    };
}

/// None for the transforms that can't be beside a durable backend: see
/// `check_replayable`.
fn transform_definition(transform: &Transform) -> Result<Option<Value>> {
    let sql = |sql: &str| {
        canonical_sql(sql, false).streamling_with_context(|| format!("failed to parse SQL: {sql}"))
    };
    Ok(match transform {
        Transform::table(table) => {
            let TableTransform {
                backend_type,
                reduce_list,
                primary_key,
                window,
                sql: query,
                lookup_versions: _,
                journal_trim: _,
                on_schema_change: _,
                telemetry: _,
            } = table;
            let backend = match backend_type {
                TableBackendType::InMemory => "in_memory",
                TableBackendType::Plugin(id) => id,
            };
            let window = match window {
                Some(window) => Some(json!(
                    canonical_expr(window, false)
                        .streamling_with_context(|| format!("failed to parse window: {window}"))?
                )),
                None => None,
            };
            let reduce_list = match reduce_list {
                Some(reduction) => Some(json!({
                    "column": reduction.column,
                    "sql": sql(&reduction.sql)?,
                })),
                None => None,
            };
            Some(node(
                "table",
                [
                    ("backend", Some(json!(backend))),
                    ("primary_key", Some(key(primary_key))),
                    ("sql", Some(json!(sql(query)?))),
                    ("window", window),
                    ("reduce_list", reduce_list),
                ],
            ))
        }
        Transform::table_agg(aggregate) => {
            let TableAggTransform {
                sql: query,
                telemetry: _,
            } = aggregate;
            Some(node("table_agg", [("sql", Some(json!(sql(query)?)))]))
        }
        Transform::sql(transform) => {
            let SqlTransform {
                primary_key,
                sql: query,
                preserve_identifier_case,
                parallelism: _,
                telemetry: _,
            } = transform;
            let query = if *preserve_identifier_case {
                canonical_sql(query, true).streamling_context("failed to parse SQL")?
            } else {
                sql(query)?
            };
            Some(node(
                "sql",
                [
                    ("primary_key", Some(key(primary_key))),
                    ("sql", Some(json!(query))),
                    (
                        "preserve_identifier_case",
                        preserve_identifier_case.then_some(json!(true)),
                    ),
                ],
            ))
        }
        Transform::plugin(plugin) => {
            let PluginTransform {
                r#type,
                from,
                options,
                primary_key,
                parallelism: _,
                telemetry: _,
                batch_size: _,
                batch_flush_interval: _,
            } = plugin;
            Some(node(
                r#type,
                [
                    ("from", Some(json!(from))),
                    ("options", plugin_options(options)?),
                    ("primary_key", primary_key.as_deref().map(key)),
                ],
            ))
        }
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const KAFKA: &str = "{ type: kafka, topic: blocks, primary_key: id }";
    const TABLES: &str = "
  tokens:
    type: table
    backend_type: durable
    primary_key: id
    window: ts >= watermark(ts) - 10
    sql: SELECT id, num, ts FROM clean
  totals:
    type: table_agg
    sql: SELECT num, count(*) AS n FROM tokens GROUP BY num
  clean:
    type: sql
    primary_key: id
    sql: SELECT id, num, ts FROM src WHERE num > 0
";

    fn define(yaml: &str) -> String {
        table_definition(&PipelineTopology::load_from_string(yaml).unwrap()).unwrap()
    }

    fn pipeline(source: &str, transforms: &str) -> String {
        define(&format!(
            "sources:\n  src: {source}\ntransforms:{transforms}sinks: {{}}\n"
        ))
    }

    /// Changing the definition of a pipeline makes its next start fail, so
    /// that needs a new `VERSION`, also when it is a dependency's doing.
    #[test]
    fn the_definition_of_a_pipeline_is_stable() {
        assert_eq!(
            pipeline(KAFKA, TABLES),
            concat!(
                r#"{"version":1,"#,
                r#""sources":{"src":{"primary_key":"id","topic":"blocks","type":"kafka"}},"#,
                r#""transforms":{"#,
                r#""clean":{"primary_key":"id","sql":"select id, num, ts from src where num > 0","type":"sql"},"#,
                r#""tokens":{"backend":"durable","primary_key":"id","sql":"select id, num, ts from clean","type":"table","window":"ts >= watermark(ts) - 10"},"#,
                r#""totals":{"sql":"select num, count(*) as n from tokens group by num","type":"table_agg"}}}"#,
            )
        );
    }

    #[test]
    fn tuning_formatting_and_what_no_table_reads_are_left_out() {
        let saved = pipeline(KAFKA, TABLES);
        let tuned = "{ type: kafka, topic: blocks, primary_key: ' id', parallelism: 4, batch_size: 10, batch_flush_interval: 1s, telemetry: { labels: { team: a } }, validate_writer_schema_ordering: false }";
        assert_eq!(saved, pipeline(tuned, TABLES));
        let reformatted = TABLES
            .replace("SELECT", "select ")
            .replace("FROM clean\n", "FROM Clean\n    lookup_versions: latest\n")
            .replace("ts >= w", "TS  >=  W");
        assert_eq!(saved, pipeline(KAFKA, &reformatted));

        let unrelated = "  volatile:
    type: table
    backend_type: in_memory
    primary_key: id
    sql: SELECT id FROM other
  reader:
    type: sql
    primary_key: id
    sql: SELECT id, lookup_eq('tokens', 'id', id, 'num') AS num FROM other
";
        assert_eq!(
            saved,
            define(&format!(
                "sources:\n  src: {KAFKA}\n  other: {KAFKA}\ntransforms:{TABLES}{unrelated}sinks:\n  out: {{ type: print, from: reader }}\n"
            ))
        );
    }

    #[test]
    fn what_decides_the_stored_rows_changes_the_definition() {
        let saved = pipeline(KAFKA, TABLES);
        for (from, to) in [
            ("topic: blocks", "topic: transactions"),
            ("primary_key: id }", "primary_key: id, filter: id > 1 }"),
            (
                "primary_key: id }",
                "primary_key: id, starting_offsets: latest }",
            ),
        ] {
            assert_ne!(saved, pipeline(&KAFKA.replace(from, to), TABLES), "{to}");
        }
        for (from, to) in [
            (
                "primary_key: id\n    window",
                "primary_key: num\n    window",
            ),
            ("num, ts FROM clean", "num + 1 AS num, ts FROM clean"),
            ("- 10", "- 20"),
            ("    window: ts >= watermark(ts) - 10\n", ""),
            ("count(*)", "sum(ts)"),
            ("num > 0", "num > 1"),
            ("durable", "another"),
            (
                "ts FROM clean",
                "lookup_eq('rates', 'id', id, 'ts') AS ts FROM clean",
            ),
        ] {
            assert_ne!(saved, pipeline(KAFKA, &TABLES.replace(from, to)), "{to}");
        }
    }

    #[test]
    fn a_table_read_by_a_lookup_is_part_of_the_definition() {
        let tables = "
  tokens:
    type: table
    backend_type: durable
    primary_key: id
    sql: SELECT id, Lookup_Eq('Rates', 'id', id, 'n') AS n FROM src
  rates:
    type: table
    backend_type: in_memory
    primary_key: id
    sql: SELECT id, n FROM src WHERE n > 0
";
        assert_ne!(
            pipeline(KAFKA, tables),
            pipeline(KAFKA, &tables.replace("n > 0", "n > 1"))
        );
    }

    #[test]
    fn plugin_options_count_unless_they_are_tuning_or_secret() {
        let saved = pipeline(
            "{ type: chain, options: { chain_id: 1, rpc_url: 'https://rpc/v2/0123456789abcdef', nested: { a: 1, b: 2 } } }",
            TABLES,
        );
        assert!(saved.contains(r#""chain_id":"1""#), "{saved}");
        assert!(!saved.contains("0123456789abcdef"), "{saved}");
        let same = "{ type: chain, options: { nested: { b: 2, a: 1, api_key: x }, rpc_url: 'https://rpc/v2/0123456789abcdef', chain_id: '1', fetch_batch_size: 9, FETCH_CONCURRENCY: 2, polling_interval_ms: 5, request_timeout_secs: 3, client_secret: x, db_password: x }, parallelism: 2 }";
        assert_eq!(saved, pipeline(same, TABLES));
        for (from, to) in [
            ("chain_id: '1'", "chain_id: '2'"),
            ("https://rpc/", "https://other/"),
            ("https://rpc/", "wss://rpc/"),
            ("https://rpc/", "https://rpc:8545/"),
            ("a: 1", "a: 2"),
            ("fetch_batch_size: 9", "bucket_seconds: 60"),
            ("type: chain", "type: other"),
        ] {
            assert_ne!(saved, pipeline(&same.replace(from, to), TABLES), "{to}");
        }
    }

    #[test]
    fn a_plugin_transform_counts_like_a_plugin_source() {
        let transforms = format!(
            "
  decoded:
    type: decoder
    from: src
    primary_key: id
    options: {{ kind: logs, api_key: x, batch_size: 5 }}
{}",
            TABLES
                .trim_start_matches('\n')
                .replace("FROM src", "FROM decoded")
        );
        let saved = pipeline(KAFKA, &transforms);
        assert!(saved.contains(r#""from":"src""#), "{saved}");
        for (from, to) in [
            ("api_key: x", "api_key: y"),
            ("batch_size: 5", "batch_size: 6"),
        ] {
            assert_eq!(
                saved,
                pipeline(KAFKA, &transforms.replace(from, to)),
                "{to}"
            );
        }
        for (from, to) in [
            ("kind: logs", "kind: traces"),
            ("type: decoder", "type: other"),
        ] {
            assert_ne!(
                saved,
                pipeline(KAFKA, &transforms.replace(from, to)),
                "{to}"
            );
        }
    }

    /// A key can be anywhere after the scheme, and can be rotated. A short path
    /// segment can be the chain.
    #[test]
    fn a_web_url_of_a_plugin_counts_without_what_can_be_its_key() {
        let with = |options: &str| {
            let source = format!("{{ type: chain, options: {{ {options} }} }}");
            pipeline(&source, TABLES)
        };
        let of = |url: &str| {
            with(&format!(
                "rpc: '{url}', all: 'https://first/v2/key, {url}', more: {{ urls: ['{url}'] }}"
            ))
        };
        let rotated = |url: &str, length| {
            let with_key = |digit: &str| url.replace("KEY", &digit.repeat(length));
            (with_key("a"), with_key("7"))
        };
        for (before, after) in [
            rotated("https://eth.rpc.io/v2/KEY", 32),
            rotated("https://eth.rpc.io/KEY/", 40),
            rotated("https://rpc.io/KEY/eth", 16),
            rotated("https://rpc.io/v1/eth?apikey=KEY", 8),
            rotated("https://rpc.io/#KEY", 8),
            rotated("https://user:KEY@rpc.io/eth", 8),
            rotated("https://KEY@rpc.io/eth", 8),
            rotated("wss://rpc.io/ws/v3/KEY", 32),
            ("https://rpc.io".into(), "https://rpc.io/".into()),
            ("https://rpc.io/eth".into(), "https://rpc.io/eth/".into()),
            ("wss://rpc.io/a".into(), "WSS://RPC.io:443/a".into()),
        ] {
            assert_eq!(of(&before), of(&after), "{after}");
        }
        for (before, after) in [
            ("http://erpc/main/evm/1", "http://erpc/main/evm/8453"),
            ("https://rpc.io/eth/v2", "https://rpc.io/base/v2"),
            ("wss://rpc.io/eth", "wss://rpc.io/base"),
            ("s3://bucket/a", "s3://bucket/b"),
            ("https://rpc.io/a", "https://rpc.com/a"),
            ("/https://rpc.io/a", "/https://rpc.io/b"),
        ] {
            assert_ne!(of(before), of(after), "{after}");
        }
    }

    #[test]
    fn hybrid_and_file_sources_are_told_apart_by_their_input() {
        let hybrid = "{ type: hybrid, primary_key: id, bounded_sources: [{ source_type: clickhouse, table_name: blocks, filter: num > 1 }], unbounded_source: { source_type: kafka, topic: live } }";
        let file = "{ type: file, path: /data/, format: csv, mode: { type: continuous, poll_interval: 1s } }";
        for (source, from, to, same) in [
            (hybrid, "num > 1", "num  >  1", true),
            (
                hybrid,
                "live }",
                "live, skip_schema_resolution: true }",
                true,
            ),
            (hybrid, "table_name: blocks", "table_name: other", false),
            (hybrid, "topic: live", "topic: other", false),
            (hybrid, "num > 1", "num > 2", false),
            (file, "1s", "2s", true),
            (file, "path: /data/", "parallelism: 3, path: /data/", true),
            (file, "/data/", "/other/", false),
            (file, "csv", "json", false),
            (
                file,
                "type: continuous, poll_interval: 1s",
                "type: bounded",
                false,
            ),
        ] {
            let changed = source.replace(from, to);
            assert_ne!(source, changed);
            let equal = pipeline(source, TABLES) == pipeline(&changed, TABLES);
            assert_eq!(equal, same, "{from} -> {to}");
        }
    }
}
