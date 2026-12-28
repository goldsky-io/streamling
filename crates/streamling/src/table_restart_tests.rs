//! Stops a pipeline with durable tables at each step of a checkpoint, restarts
//! it, and compares every row its sink ever got with an uninterrupted run.
//!
//! A run is a process of its own, so a crash loses all it held in memory. Only
//! the state backend (SQLite) and what the table backend committed reach the
//! next run.

mod plugins;
mod servers;

use crate::table_tests::pipeline_of;
use datafusion::arrow::json::LineDelimitedWriter;
use rdkafka::types::RDKafkaRespErr;
use servers::{PAGE, Servers, TOPIC};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use streamling_config::{SqliteStateBackendConfig, StateBackendConfig, StateBackendType};
use streamling_connectors::table_providers::memory::get_memory_sink_results;
use streamling_core::checkpoints::checkpoint_management::{
    CheckpointMessage, extract_checkpoint_messages,
};
use streamling_core::plugin::register_plugin_module;
use streamling_plugin::table_store::testing::{FILE, MemoryDatabase};
use tokio::sync::MutexGuard;

const DIR: &str = "STREAMLING_RESTART_TEST_DIR";
const STOP: &str = "STREAMLING_RESTART_TEST_STOP";
const STOP_AT: &str = "STREAMLING_RESTART_TEST_STOP_AT";
const HTTP: &str = "STREAMLING_RESTART_TEST_HTTP";
const BROKERS: &str = "STREAMLING_RESTART_TEST_BROKERS";

const FILES: usize = 3;
const ROWS_PER_FILE: usize = 100;
/// Rows of the source `few`, which ends long before the others.
const FEW: usize = 5;
const ROWS: usize = FILES * ROWS_PER_FILE;
/// Rows the sink has when the first epoch is asked for, inside the first file.
const FIRST_EPOCH_AT: usize = 20;
/// Rows the sink has at the stop, before a second epoch, if any. Inside the
/// second file.
const SECOND_EPOCH_AT: usize = 130;

/// Where a run stops. Every stop but the graceful ones is a crash.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stop {
    /// The tables' first epoch, which they ask for before any source reads, is
    /// committed.
    AfterFirstCommit,
    Gracefully,
    /// Shutdown comes while the source has the marker of the second epoch, but
    /// may have to wait to send it.
    GracefullyInAnEpoch,
    /// After the first epoch's Finalizer, before anything else.
    AfterFinalizer,
    /// Rows after the first epoch, and no marker behind them.
    BeforeMarker,
    /// The second epoch is staged, not committed.
    AfterPrepare,
    /// The second epoch is committed; no source knows it yet.
    BeforeFinalizer,
}

const STOPS: [Stop; 7] = [
    Stop::AfterFirstCommit,
    Stop::Gracefully,
    Stop::GracefullyInAnEpoch,
    Stop::AfterFinalizer,
    Stop::BeforeMarker,
    Stop::AfterPrepare,
    Stop::BeforeFinalizer,
];

impl Stop {
    fn is_graceful(self) -> bool {
        matches!(self, Stop::Gracefully | Stop::GracefullyInAnEpoch)
    }
}

/// A row of the source: later rows replace earlier ones of the same `id`, so a
/// row applied twice or out of order changes the totals.
struct Row {
    seq: u64,
    id: u64,
    k: u64,
    num: u64,
}

fn row(seq: u64) -> Row {
    let id = seq * 7 % 40;
    Row {
        seq,
        id,
        k: id % 3,
        num: seq * seq % 101,
    }
}

/// What the sink gets if the source sends the rows `seqs` in this order: with
/// each, the total of its group over all rows up to it.
fn running_totals(seqs: impl IntoIterator<Item = u64>) -> Vec<(u64, u64)> {
    let mut nums = BTreeMap::new();
    let mut total = |row: Row| {
        nums.insert(row.id, (row.k, row.num));
        let group = nums.values().filter(|(k, _)| *k == row.k);
        group.map(|(_, num)| num).sum()
    };
    seqs.into_iter().map(|seq| (seq, total(row(seq)))).collect()
}

fn write_source(dir: &Path) {
    std::fs::create_dir_all(dir.join("src")).unwrap();
    std::fs::create_dir_all(dir.join("few")).unwrap();
    std::fs::write(dir.join("few/0.csv"), csv(0..FEW)).unwrap();
    for number in 0..FILES {
        let path = dir.join(format!("src/{number}.csv"));
        let first = number * ROWS_PER_FILE;
        std::fs::write(&path, csv(first..first + ROWS_PER_FILE)).unwrap();
        let modified =
            std::time::SystemTime::now() - Duration::from_secs(60 * (FILES - number) as u64);
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(modified).unwrap();
    }
}

fn csv(seqs: std::ops::Range<usize>) -> String {
    let mut csv = String::from("seq,id,k,num\n");
    for seq in seqs {
        let Row { seq, id, k, num } = row(seq as u64);
        writeln!(csv, "{seq},{id},{k},{num}").unwrap();
    }
    csv
}

/// A source of `ROWS` rows with a table over it, and a sink that gets the totals
/// as of each row.
struct Scenario {
    /// YAML, in which `DIR` stands for the directory of a run.
    sources: String,
    /// YAML of a transform between the source and the table, if any.
    input: Option<String>,
    /// YAML, for a table that has another source.
    more_tables: &'static str,
    /// YAML, for a sink that isn't fed by the table.
    more_sinks: &'static str,
    servers: Option<Servers>,
}

impl Scenario {
    fn new(sources: impl Into<String>) -> Self {
        Self {
            sources: sources.into(),
            input: None,
            more_tables: "",
            more_sinks: "",
            servers: None,
        }
    }

    fn files(mode: &str) -> Self {
        Self::new(file_source("src", "src", mode))
    }

    fn plugin(mode: &str) -> Self {
        Self::new(format!(
            "  src: {{ type: restart.rows, primary_key: seq, options: {{ mode: {mode} }} }}\n"
        ))
    }

    fn yaml(&self, dir: &Path) -> String {
        let Self {
            sources,
            input,
            more_tables,
            more_sinks,
            ..
        } = self;
        let sources = sources.replace("DIR", &dir.display().to_string());
        let (from, input) = match input {
            None => ("src", String::new()),
            Some(input) => ("input", format!("\n  input: {input}")),
        };
        format!(
            "sources:
{sources}
transforms:{input}
  tokens: {{ type: table, backend_type: memory, primary_key: id, sql: SELECT * FROM {from} }}
  totals:
    type: table_agg
    sql: SELECT k, sum(num) AS total FROM tokens GROUP BY k
  running:
    type: sql
    primary_key: seq
    sql: SELECT seq, lookup_eq('totals', 'k', k, 'total') AS running FROM tokens
{more_tables}
sinks:
  out: {{ type: memory, from: running }}
{more_sinks}"
        )
    }
}

fn sql(sql: &str) -> Option<String> {
    Some(format!("{{ type: sql, primary_key: seq, sql: \"{sql}\" }}"))
}

fn file_source(name: &str, directory: &str, mode: &str) -> String {
    format!(
        "  {name}: {{ type: file, path: DIR/{directory}/, format: csv, primary_key: seq, mode: {{ type: {mode} }} }}\n"
    )
}

/// The rows that the sources of `yaml` have in `few`.
fn rows_of_few(yaml: &str) -> usize {
    if yaml.contains("/few/") { FEW } else { 0 }
}

/// The rows the memory sink `name` got so far, as JSON.
pub(super) fn sink_json(name: &str) -> Vec<String> {
    let mut json = Vec::new();
    let mut writer = LineDelimitedWriter::new(&mut json);
    for batch in get_memory_sink_results(name).unwrap_or_default() {
        writer.write(&batch).unwrap();
    }
    writer.finish().unwrap();
    let json = String::from_utf8(json).unwrap();
    json.lines().map(str::to_owned).collect()
}

/// The rows the sink got so far, as `(seq, running)`.
fn sink_rows() -> Vec<(u64, u64)> {
    sink_json("out")
        .iter()
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            let number = |name: &str| row[name].to_string().trim_matches('"').parse().unwrap();
            (number("seq"), number("running"))
        })
        .collect()
}

/// The last epoch at which the source confirmed to the sink that it saved its
/// position.
fn finalized_epoch(sink: &str) -> Option<u64> {
    get_memory_sink_results(sink)
        .unwrap_or_default()
        .iter()
        .flat_map(|batch| extract_checkpoint_messages(batch.schema().metadata()))
        .filter_map(|message| match message {
            CheckpointMessage::Finalizer(epoch) => Some(epoch.0),
            _ => None,
        })
        .max()
}

/// Leaves what the sink got for the test.
fn save_output(dir: &Path) {
    let mut out = String::new();
    for (seq, running) in sink_rows() {
        writeln!(out, "{seq} {running}").unwrap();
    }
    std::fs::write(dir.join("out"), out).unwrap();
    let added = sink_json("added_out").join("\n");
    std::fs::write(dir.join("added_out"), added).unwrap();
}

/// Lets the tables apply one batch at a time until `done`.
async fn advance_until<'a>(
    database: &'a MemoryDatabase,
    held: &mut Option<MutexGuard<'a, ()>>,
    done: impl Fn() -> bool,
) {
    while !done() {
        // The mutex is fair: a waiting transaction gets it first.
        held.take();
        *held = Some(database.write_gate.lock().await);
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
}

async fn stop_at(stop: Stop, second_epoch_at: usize, database: &MemoryDatabase, dir: &Path) {
    let mut held = Some(database.write_gate.lock().await);
    if stop == Stop::AfterFirstCommit {
        advance_until(database, &mut held, || database.epoch() == 1).await;
        save_output(dir);
        std::process::abort();
    }
    let rows = |count: usize| move || sink_rows().len() >= count;
    advance_until(database, &mut held, rows(FIRST_EPOCH_AT)).await;
    let few = rows_of_few(&std::fs::read_to_string(dir.join("pipeline.yaml")).unwrap());
    let few_ended = || sink_json("added_out").len() == few;
    advance_until(database, &mut held, few_ended).await;
    database.checkpoint_wanted.notify_one();
    advance_until(database, &mut held, || finalized_epoch("out") == Some(1)).await;
    if stop != Stop::AfterFinalizer {
        advance_until(database, &mut held, rows(second_epoch_at)).await;
    }
    // Held until the abort.
    let mut gates = Vec::new();
    match stop {
        Stop::Gracefully | Stop::GracefullyInAnEpoch => {
            if stop == Stop::GracefullyInAnEpoch {
                database.checkpoint_wanted.notify_one();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            streamling_core::shutdown::request_shutdown();
            return advance_until(database, &mut held, || false).await;
        }
        Stop::AfterFirstCommit | Stop::AfterFinalizer | Stop::BeforeMarker => {}
        Stop::AfterPrepare => {
            gates.push(database.commit_gate.lock().await);
            database.checkpoint_wanted.notify_one();
            advance_until(database, &mut held, || database.staged() == Some(2)).await;
        }
        Stop::BeforeFinalizer => {
            gates.push(database.committed_gate.lock().await);
            database.checkpoint_wanted.notify_one();
            advance_until(database, &mut held, || database.epoch() == 2).await;
        }
    }
    save_output(dir);
    std::process::abort();
}

/// The pipeline in `dir`, which keeps its state there.
fn child_pipeline(dir: &Path, checkpoint_interval_sec: u64) -> crate::Streamling {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .init();
    let tables = dir.join("tables").display().to_string();
    let options = [(FILE, tables.as_str())];
    let yaml = std::fs::read_to_string(dir.join("pipeline.yaml")).unwrap();
    let mut pipeline = pipeline_of("restart", &yaml, &options).unwrap();
    let config = &mut pipeline.app_config;
    config.state_backend = StateBackendConfig {
        backend_type: StateBackendType::Sqlite,
        postgres: None,
        sqlite: Some(SqliteStateBackendConfig {
            database_path: dir.join("state.db").display().to_string(),
            max_connections: None,
            state_table_name: None,
        }),
    };
    // Rows of one batch see each other, so a row's lookup would depend on where
    // the batches of a run begin.
    config.record_batch_size = 1;
    register_plugin_module(plugins::get_module(), config).unwrap();
    config.checkpoint_interval_sec = checkpoint_interval_sec;
    pipeline
}

/// One run of the pipeline; [`Scenario::run`] starts it in a process of its own.
#[test]
fn child() {
    let Some(dir) = std::env::var_os(DIR).map(PathBuf::from) else {
        return;
    };
    let stop = std::env::var(STOP).ok().map(|name| {
        let named = |stop: &Stop| format!("{stop:?}") == name;
        let second_epoch_at = std::env::var(STOP_AT).unwrap().parse().unwrap();
        (STOPS.into_iter().find(named).unwrap(), second_epoch_at)
    });

    let database = MemoryDatabase::of("restart");
    // Epochs come from `checkpoint_wanted` only.
    let mut pipeline = child_pipeline(&dir, 3600);
    let config = &mut pipeline.app_config;
    if let Ok(http) = std::env::var(HTTP) {
        config.clickhouse_source.connection.url = http.clone();
        config.clickhouse_source.connection.database = "default".to_string();
        config.clickhouse_source.page_size = Some(PAGE);
        config.kafka_source.brokers = std::env::var(BROKERS).unwrap();
        config.kafka_source.schema_registry_url = Some(http);
        config.kafka_source.consumer_group_id = Some("restart".to_string());
    }

    // Any other run ends by itself.
    let yaml = std::fs::read_to_string(dir.join("pipeline.yaml")).unwrap();
    let endless = ["continuous", "kafka"]
        .iter()
        .any(|word| yaml.contains(word));
    if matches!(stop, Some((Stop::AfterFirstCommit, _))) {
        database.checkpoint_wanted.notify_one();
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        // Not in the pipeline's task: `start` blocks the thread that polls it, which
        // can lose the wakeups of whatever else that thread waits for.
        let stopped = (Arc::clone(&database), dir.clone());
        #[allow(clippy::disallowed_methods)]
        let control = tokio::spawn(async move {
            let (database, dir) = stopped;
            match stop {
                Some((stop, second_epoch_at)) => {
                    stop_at(stop, second_epoch_at, &database, &dir).await;
                }
                None if !endless => {}
                None => {
                    let last = |(seq, _): &(u64, u64)| *seq + 1 == ROWS as u64;
                    while !sink_rows().last().is_some_and(last) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    streamling_core::shutdown::request_shutdown();
                }
            }
            std::future::pending::<()>().await
        });
        tokio::select! {
            result = pipeline.start() => result.unwrap(),
            result = control => result.unwrap(),
            () = tokio::time::sleep(Duration::from_secs(60)) => panic!(
                "still running, the sink has {} rows and the tables epoch {}",
                sink_rows().len(),
                database.epoch()
            ),
        }
    });
    save_output(&dir);
}

/// What the sinks got from one run, and what the run logged.
struct Run {
    rows: Vec<(u64, u64)>,
    /// How many rows `added_out` got.
    added: usize,
    log: String,
}

impl Run {
    fn new(dir: &Path, output: std::process::Output, crashes: bool) -> Self {
        let ended = match output.status.code() {
            Some(code) => code == 0 && !crashes,
            // Aborted: killed by a signal.
            None => crashes,
        };
        let log = log_of(output.clone());
        assert!(ended, "{}\n{log}", output.status);
        let rows = std::fs::read_to_string(dir.join("out"))
            .unwrap()
            .lines()
            .map(|line| {
                let (seq, running) = line.split_once(' ').unwrap();
                (seq.parse().unwrap(), running.parse().unwrap())
            })
            .collect();
        let added = std::fs::read_to_string(dir.join("added_out")).unwrap();
        let added = added.lines().count();
        Self { rows, added, log }
    }
}

/// Runs the test `child` on what `dir` has.
fn command(child: &str, dir: &Path) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "--nocapture"])
        .arg(format!("table_restart_tests::{child}"))
        .env(DIR, dir);
    command
}

impl Scenario {
    fn start(&self, dir: &Path, stop: Option<(Stop, usize)>) -> std::process::Output {
        std::fs::write(dir.join("pipeline.yaml"), self.yaml(dir)).unwrap();
        let mut command = command("child", dir);
        if let Some(servers) = &self.servers {
            command
                .env(HTTP, &servers.http)
                .env(BROKERS, &servers.brokers);
        }
        if let Some((stop, second_epoch_at)) = stop {
            command
                .env(STOP, format!("{stop:?}"))
                .env(STOP_AT, second_epoch_at.to_string());
        }
        command.output().unwrap()
    }

    fn run(&self, dir: &Path, stop: Option<(Stop, usize)>) -> Run {
        let crashes = stop.is_some_and(|(stop, _)| !stop.is_graceful());
        Run::new(dir, self.start(dir, stop), crashes)
    }

    /// What an uninterrupted run sends.
    fn uninterrupted(&self) -> Vec<(u64, u64)> {
        let dir = directory();
        let rows = self.run(dir.path(), None).rows;
        assert_eq!(rows, running_totals(rows.iter().map(|(seq, _)| *seq)));
        let seqs: BTreeSet<u64> = rows.iter().map(|(seq, _)| *seq).collect();
        assert!(seqs.into_iter().eq(0..ROWS as u64), "a row is missing");
        rows
    }

    /// Stops a run and starts another. Together they must send what the
    /// `uninterrupted` one does; only the rows after the last checkpoint come
    /// twice. Returns how many rows the first one sent, and how many of them the
    /// checkpoint has.
    fn restart(&self, stop: (Stop, usize), uninterrupted: &[(u64, u64)]) -> (usize, usize) {
        let dir = directory();
        let first = self.run(dir.path(), Some(stop));
        let before = first.rows;
        assert!(before.len() < uninterrupted.len(), "{stop:?}: at the end");
        assert_eq!(before, uninterrupted[..before.len()], "{stop:?}");
        let in_tables = rows_in_tables(dir.path());

        let second = self.run(dir.path(), None);
        let after = second.rows;
        if stop.0 != Stop::AfterFirstCommit {
            assert_eq!(first.added, rows_of_few(&self.sources), "{stop:?}");
            assert_eq!(second.added, 0, "{stop:?} reads a finished source again");
        }
        assert!(after.len() <= uninterrupted.len(), "{stop:?}");
        let resumed_at = uninterrupted.len() - after.len();
        assert_eq!(after, uninterrupted[resumed_at..], "{stop:?}");
        assert!(before.len() >= resumed_at, "{stop:?} lost rows");
        let taken = uninterrupted[..resumed_at]
            .iter()
            .map(|(seq, _)| (row(*seq).id, *seq));
        assert_eq!(taken.collect::<BTreeMap<_, _>>(), in_tables, "{stop:?}");
        (before.len(), resumed_at)
    }
}

/// With the files of the source.
fn directory() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_source(dir.path());
    dir
}

fn log_of(output: std::process::Output) -> String {
    let log = [output.stdout, output.stderr].concat();
    String::from_utf8_lossy(&log).into_owned()
}

/// The rows that the last checkpoint of a run has, as `seq` by `id`.
fn rows_in_tables(dir: &Path) -> BTreeMap<u64, u64> {
    let database = MemoryDatabase::default();
    database.keep_in(&dir.join("tables")).unwrap();
    let seq_by_id = |row: &String| {
        let row: serde_json::Value = serde_json::from_str(row).unwrap();
        // The rows of the aggregate have none.
        Some((row["id"].as_u64()?, row["seq"].as_u64()?))
    };
    let rows = database.rows("tokens");
    rows.iter().filter_map(seq_by_id).collect()
}

/// Restarts `scenario` after every stop. Returns how many rows the restarts after
/// a graceful one repeat.
fn restart_after_every_stop(scenario: &Scenario) -> Vec<usize> {
    let uninterrupted = scenario.uninterrupted();
    let mut repeated = Vec::new();
    for stop in STOPS {
        let (sent, resumed_at) = scenario.restart((stop, SECOND_EPOCH_AT), &uninterrupted);
        match stop {
            Stop::Gracefully | Stop::GracefullyInAnEpoch => repeated.push(sent - resumed_at),
            Stop::AfterFirstCommit => assert!(resumed_at < SECOND_EPOCH_AT, "{resumed_at}"),
            Stop::BeforeFinalizer => assert!(resumed_at >= SECOND_EPOCH_AT, "{resumed_at}"),
            _ => assert!((FIRST_EPOCH_AT..SECOND_EPOCH_AT).contains(&resumed_at)),
        }
    }
    repeated
}

#[test]
fn restarts_over_bounded_files_repeat_the_uninterrupted_run() {
    assert_eq!(
        restart_after_every_stop(&Scenario::files("bounded")),
        [0, 0]
    );
}

#[test]
fn restarts_over_continuous_files_repeat_the_uninterrupted_run() {
    assert_eq!(
        restart_after_every_stop(&Scenario::files("continuous")),
        [0, 0]
    );
}

#[test]
fn restarts_over_kafka_repeat_the_uninterrupted_run() {
    assert_eq!(restart_after_every_stop(&kafka()), [0, 0]);
}

fn kafka() -> Scenario {
    let mut kafka = Scenario::new(format!(
        "  src: {{ type: kafka, topic: {TOPIC}, starting_offsets: earliest, primary_key: seq }}\n"
    ));
    kafka.servers = Some(Servers::start(&[], 0..ROWS as u64, 0));
    kafka
}

/// The tables would miss them, and every total from then on be wrong.
#[test]
fn rows_that_kafka_deleted_before_they_were_read_fail_the_restart() {
    let kafka = kafka();
    let dir = directory();
    kafka.run(dir.path(), Some((Stop::AfterFinalizer, SECOND_EPOCH_AT)));
    let read = rows_in_tables(dir.path()).into_values().max().unwrap() + 1;
    kafka.servers.as_ref().unwrap().drop_rows();
    let output = kafka.start(dir.path(), None);
    assert!(!output.status.success());
    let log = log_of(output);
    let error = format!(
        "partition 0 of topic '{TOPIC}' starts at offset {}, but source 'src' has read it only up to offset {read}",
        ROWS + 2
    );
    assert!(log.contains(&error), "{log}");
}

#[test]
fn rows_that_kafka_deleted_while_the_source_was_behind_fail_the_run() {
    let kafka = kafka();
    let servers = kafka.servers.as_ref().unwrap();
    servers.fail_the_next_fetch(RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_OUT_OF_RANGE);
    let output = kafka.start(directory().path(), None);
    assert!(!output.status.success());
    let log = log_of(output);
    assert!(
        log.contains(&format!("can't read on in topic '{TOPIC}'")),
        "{log}"
    );
}

/// The plugin reports its position with every marker, and the tables hold it. The
/// source also finishes with its last batch, which must not get lost.
#[test]
fn restarts_over_a_plugin_source_repeat_the_uninterrupted_run() {
    for mode in ["bounded", "continuous"] {
        let mut plugin = Scenario::plugin(mode);
        plugin.input = Some("{ type: restart.same, primary_key: seq, from: src }".to_string());
        assert_eq!(restart_after_every_stop(&plugin), [0, 0], "{mode}");
    }
}

/// It resumes from the position that it saved itself, as does one that began to
/// report after the last checkpoint.
#[test]
fn a_plugin_source_without_a_position_in_the_tables_runs_with_a_warning() {
    let silent = "Plugin source 'src' can't report its position to the tables that it feeds";
    let missing = "Checkpoint 1 of the tables has no position of plugin source 'src'";
    for (options, warning) in [("bounded, silent: true", silent), ("bounded", missing)] {
        let plugin = Scenario::plugin(options);
        let dir = directory();
        let stop = (Stop::AfterFinalizer, SECOND_EPOCH_AT);
        let before = plugin.run(dir.path(), Some(stop));
        assert_eq!(before.log.contains(silent), warning == silent, "{options}");
        assert_eq!(
            forget_positions(dir.path()),
            usize::from(warning == missing)
        );

        let after = plugin.run(dir.path(), None);
        assert!(after.log.contains(warning), "{options}: {}", after.log);
        let uninterrupted = running_totals(0..ROWS as u64);
        assert!(after.rows.len() < ROWS, "{options}");
        assert_eq!(
            after.rows,
            uninterrupted[ROWS - after.rows.len()..],
            "{options}"
        );
    }
}

#[test]
fn a_plugin_transform_with_state_is_refused() {
    let mut plugin = Scenario::plugin("bounded");
    let input = "{ type: restart.same, primary_key: seq, from: src, options: { stateful: 'yes' } }";
    plugin.input = Some(input.to_string());
    let output = plugin.start(directory().path(), None);
    assert!(!output.status.success());
    let log = log_of(output);
    let error = "transform 'input' can't be restored with tables on a durable backend: plugin \
                 'restart.same' does not declare that it keeps no state";
    assert!(log.contains(error), "{log}");
}

/// A source that ends leaves the checkpoints to the others.
#[test]
fn restarts_after_one_source_finished_repeat_the_uninterrupted_run() {
    for mode in ["bounded", "continuous"] {
        let mut scenario = Scenario::files(mode);
        scenario.sources += &file_source("few", "few", "bounded");
        scenario.more_tables = "  few_rows: { type: table, backend_type: memory, primary_key: seq, sql: SELECT * FROM few }";
        scenario.more_sinks = "  added_out: { type: memory, from: few_rows }\n";
        assert_eq!(restart_after_every_stop(&scenario), [0, 0], "{mode}");
    }
}

/// Holds the second file of the source back until the source `few` finished.
#[test]
fn child_without_tables() {
    let Some(dir) = std::env::var_os(DIR).map(PathBuf::from) else {
        return;
    };
    let pipeline = child_pipeline(&dir, 1);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let until = async |done: &dyn Fn() -> bool| {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let control = async {
            let held = dir.join("held.csv");
            if held.exists() {
                until(&|| sink_json("added_out").len() == FEW).await;
                until(&|| finalized_epoch("added_out").is_some()).await;
                std::fs::rename(held, dir.join("src/1.csv")).unwrap();
            }
            let rows = std::fs::read_dir(dir.join("src")).unwrap().count() * ROWS_PER_FILE;
            let last = |(seq, _): &(u64, u64)| *seq + 1 == rows as u64;
            until(&|| sink_rows().last().is_some_and(last)).await;
            // The epoch in flight may be without the last rows.
            let epoch = finalized_epoch("out").unwrap_or(0);
            until(&|| finalized_epoch("out") >= Some(epoch + 2)).await;
        };
        tokio::select! {
            result = pipeline.start() => result.unwrap(),
            () = control => {}
            () = tokio::time::sleep(Duration::from_secs(60)) => {
                panic!("still running, the sink has epoch {:?}", finalized_epoch("out"))
            }
        }
    });
    save_output(&dir);
    std::process::abort();
}

/// Without tables, each source saves its position when an epoch finalizes.
#[test]
fn a_live_source_saves_its_position_after_another_one_finished() {
    let dir = directory();
    let dir = dir.path();
    let sources = [
        file_source("src", "src", "continuous"),
        file_source("few", "few", "bounded"),
    ]
    .concat();
    let yaml = format!(
        "sources:
{sources}
transforms:
  running: {{ type: sql, primary_key: seq, sql: 'SELECT seq, num AS running FROM src' }}
sinks:
  out: {{ type: memory, from: running }}
  added_out: {{ type: memory, from: few }}
"
    );
    let yaml = yaml
        .replace("DIR", &dir.display().to_string())
        .replace("continuous", "continuous, poll_interval: 1s");
    std::fs::write(dir.join("pipeline.yaml"), yaml).unwrap();
    let run = || {
        let output = command("child_without_tables", dir).output().unwrap();
        Run::new(dir, output, true)
    };
    let seqs = |run: &Run| run.rows.iter().map(|(seq, _)| *seq).collect::<Vec<_>>();

    let last = dir.join("last.csv");
    std::fs::rename(dir.join("src/2.csv"), &last).unwrap();
    std::fs::rename(dir.join("src/1.csv"), dir.join("held.csv")).unwrap();
    let before = run();
    assert_eq!(before.added, FEW);
    assert_eq!(seqs(&before), Vec::from_iter(0..200));

    std::fs::rename(last, dir.join("src/2.csv")).unwrap();
    let after = run();
    assert_eq!(after.added, 0, "reads a finished source again");
    assert_eq!(seqs(&after), Vec::from_iter(200..300));
}

/// Both scans of the source read one shared stream, which has one position.
#[test]
fn restarts_over_a_source_that_a_cte_reads_twice_repeat_the_uninterrupted_run() {
    let mut twice = Scenario::files("bounded");
    twice.input = sql(
        "WITH twice AS (SELECT * FROM src UNION ALL SELECT * FROM src WHERE seq < 0) \
         SELECT * FROM twice",
    );
    assert_eq!(restart_after_every_stop(&twice), [0, 0]);
}

/// The optimizer drops the scan of `unread`, which thus never has a position. A
/// checkpoint must not wait for one, nor a restart miss it.
#[test]
fn restarts_with_a_pruned_scan_repeat_the_uninterrupted_run() {
    let mut pruned = Scenario::files("bounded");
    pruned.sources += &file_source("unread", "src", "bounded");
    pruned.input = sql("SELECT * FROM src UNION ALL SELECT * FROM unread WHERE 1 = 0");
    assert_eq!(restart_after_every_stop(&pruned), [0, 0]);
}

/// DataFusion computes such a key as `Utf8View`.
#[test]
fn restarts_with_groups_by_a_cast_to_varchar_repeat_the_uninterrupted_run() {
    let mut cast = Scenario::files("bounded");
    cast.input = sql("SELECT seq, id, num, CAST(k AS VARCHAR) AS k FROM src");
    assert_eq!(restart_after_every_stop(&cast), [0, 0]);
}

/// A checkpoint has whole pages, so a stop inside one repeats its rows.
#[test]
fn restarts_over_clickhouse_repeat_the_uninterrupted_run() {
    for start_at in ["", ", start_at: '0'"] {
        let mut clickhouse = Scenario::new(format!(
            "  src: {{ type: clickhouse, table_name: archive, primary_key: seq{start_at} }}\n"
        ));
        let rows = 0..ROWS as u64;
        clickhouse.servers = Some(Servers::start(&[("archive", rows)], 0..0, 0));
        restart_after_every_stop(&clickhouse);
    }
}

/// Rows in the ClickHouse tables of [`hybrid`].
const ARCHIVED: u64 = 200;

/// Reads the rows up to `ARCHIVED` from `phases`: ClickHouse tables, their rows
/// and the row to start at. The topic goes on one row before that.
fn hybrid(phases: &[(&str, std::ops::Range<u64>, Option<u64>)]) -> Scenario {
    let mut bounded = String::new();
    for (table, _, start_at) in phases {
        let start_at =
            start_at.map(|seq| format!(", start_at: '{}'", seq * servers::BLOCKS_PER_ROW));
        let start_at = start_at.unwrap_or_default();
        bounded +=
            &format!("      - {{ source_type: clickhouse, table_name: {table}{start_at} }}\n");
    }
    let mut hybrid = Scenario::new(format!(
        "  src:
    type: hybrid
    primary_key: seq
    bounded_sources:
{bounded}    unbounded_source: {{ source_type: kafka, topic: {TOPIC}, start_at: earliest }}
    offset_table: {{ topic_name: {TOPIC}, table_name: kafka_offsets }}
"
    ));
    let tables: Vec<_> = phases
        .iter()
        .map(|(table, rows, _)| (*table, rows.clone()))
        .collect();
    let servers = Servers::start(&tables, ARCHIVED - 10..ROWS as u64, 9);
    hybrid.servers = Some(servers);
    hybrid
}

/// Stops within the phase that ends after `handoff` rows, with all of its rows
/// sent and none of the next phase, and within the next one. Returns after how
/// many rows each restart resumed. Repeats that until one did at the handoff: how
/// far the source is ahead of the tables decides.
fn restart_around(
    hybrid: &Scenario,
    handoff: usize,
    stops: &[Stop],
    uninterrupted: &[(u64, u64)],
) -> Vec<usize> {
    let mut resumed = Vec::new();
    for _ in 0..5 {
        for stop in stops {
            for second_epoch_at in [handoff - 50, handoff, handoff + PAGE] {
                let (_, resumed_at) = hybrid.restart((*stop, second_epoch_at), uninterrupted);
                resumed.push(resumed_at);
            }
        }
        if resumed.contains(&handoff) {
            return resumed;
        }
    }
    panic!("none resumed after {handoff} rows: {resumed:?}");
}

#[test]
fn restarts_over_a_hybrid_source_repeat_the_uninterrupted_run() {
    let hybrid = hybrid(&[("archive", 0..ARCHIVED, None)]);
    let uninterrupted = hybrid.uninterrupted();
    let handoff = ARCHIVED as usize;
    let resumed = restart_around(&hybrid, handoff, &STOPS, &uninterrupted);
    assert!(resumed.iter().any(|at| *at > handoff), "{resumed:?}");
}

/// The phases save their position under one key, and the second one has keys
/// that the first one passed.
#[test]
fn restarts_over_a_hybrid_source_with_two_archives_repeat_the_uninterrupted_run() {
    for start_at in [None, Some(100)] {
        let old = 0..120;
        let new = 60..ARCHIVED;
        let first = old.end as usize;
        let last = first + (new.end - start_at.unwrap_or(new.start)) as usize;
        let hybrid = hybrid(&[("old", old, None), ("new", new, start_at)]);
        let uninterrupted = hybrid.uninterrupted();
        let stops = [Stop::Gracefully, Stop::BeforeFinalizer];
        let around = |handoff| restart_around(&hybrid, handoff, &stops, &uninterrupted);
        let resumed = [around(first), around(last)].concat();
        let in_second = |at: &usize| (first + 1..last).contains(at);
        assert!(resumed.iter().any(in_second), "{resumed:?}");
    }
}

/// Removes what a run left under this name, with the files that SQLite keeps
/// beside its database.
fn lose(dir: &Path, name: &str) {
    for file in std::fs::read_dir(dir).unwrap() {
        let file = file.unwrap();
        if file.file_name().to_string_lossy().starts_with(name) {
            std::fs::remove_file(file.path()).unwrap();
        }
    }
}

/// The positions in the tables' checkpoint are all a restart needs.
#[test]
fn a_restart_without_the_state_backend_repeats_the_uninterrupted_run() {
    for mode in ["bounded", "continuous"] {
        let files = Scenario::files(mode);
        let dir = directory();
        let stop = (Stop::AfterFinalizer, SECOND_EPOCH_AT);
        files.run(dir.path(), Some(stop));
        lose(dir.path(), "state.db");
        let after = files.run(dir.path(), None).rows;
        let uninterrupted = running_totals(0..ROWS as u64);
        assert!(after.len() < ROWS, "{mode}");
        assert_eq!(after, uninterrupted[ROWS - after.len()..], "{mode}");
    }
}

#[test]
fn a_restart_with_empty_tables_warns_about_the_rows_they_miss() {
    for mode in ["bounded", "continuous"] {
        let files = Scenario::files(mode);
        let dir = directory();
        files.run(dir.path(), Some((Stop::AfterFinalizer, SECOND_EPOCH_AT)));
        let warning = "The tables are empty, but source 'src' resumes from a saved position";
        assert!(!files.run(dir.path(), None).log.contains(warning), "{mode}");
        lose(dir.path(), "tables");
        let log = files.run(dir.path(), None).log;
        assert!(log.contains(warning), "{mode}: {log}");
    }
}

/// Drops the positions from the tables' checkpoint. Returns how many it had.
fn forget_positions(dir: &Path) -> usize {
    let tables = dir.join("tables");
    let mut saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&tables).unwrap()).unwrap();
    let positions = saved["positions"].as_array_mut().unwrap();
    let count = positions.drain(..).count();
    std::fs::write(&tables, saved.to_string()).unwrap();
    count
}

/// From its beginning, it would repeat rows that the tables hold.
#[test]
fn a_source_of_a_table_without_a_position_in_its_checkpoint_fails() {
    let dir = directory();
    let files = Scenario::files("bounded");
    files.run(dir.path(), Some((Stop::BeforeFinalizer, SECOND_EPOCH_AT)));

    assert_eq!(forget_positions(dir.path()), 1);

    let output = files.start(dir.path(), None);
    assert!(!output.status.success());
    let log = log_of(output);
    let error = "source 'src' has no position in checkpoint 2 of the tables it feeds";
    assert!(log.contains(error), "{log}");
}

/// The tables' checkpoint has no position for it, and needs none.
#[test]
fn a_source_added_for_a_sink_starts_from_its_beginning() {
    let dir = directory();
    let mut scenario = Scenario::files("bounded");
    let stop = (Stop::BeforeFinalizer, SECOND_EPOCH_AT);
    scenario.run(dir.path(), Some(stop));

    scenario.sources += &file_source("added", "src", "bounded");
    scenario.more_sinks = "  added_out: { type: memory, from: added }\n";
    let after = scenario.run(dir.path(), None);
    let uninterrupted = running_totals(0..ROWS as u64);
    assert_eq!(after.rows, uninterrupted[ROWS - after.rows.len()..]);
    assert_eq!(after.added, ROWS);
}
