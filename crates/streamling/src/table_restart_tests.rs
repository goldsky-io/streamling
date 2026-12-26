//! Stops a pipeline with durable tables at each step of a checkpoint, restarts
//! it, and compares every row its sink ever got with an uninterrupted run.
//!
//! A run is a process of its own, so a crash loses all it held in memory. Only
//! the state backend (SQLite), the table backend's committed rows and what the
//! sink got reach the next run.

use crate::table_tests::pipeline_of;
use datafusion::arrow::json::LineDelimitedWriter;
use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use streamling_config::{SqliteStateBackendConfig, StateBackendConfig, StateBackendType};
use streamling_connectors::table_providers::memory::get_memory_sink_results;
use streamling_core::checkpoints::checkpoint_management::{
    CheckpointMessage, extract_checkpoint_messages,
};
use streamling_plugin::table_store::testing::{FILE, MemoryDatabase};
use tokio::sync::MutexGuard;

const DIR: &str = "STREAMLING_RESTART_TEST_DIR";
const MODE: &str = "STREAMLING_RESTART_TEST_MODE";
const STOP: &str = "STREAMLING_RESTART_TEST_STOP";

const FILES: usize = 3;
const ROWS_PER_FILE: usize = 100;
const ROWS: usize = FILES * ROWS_PER_FILE;
/// Rows the sink has when the first epoch is asked for, inside the first file.
const FIRST_EPOCH_AT: usize = 20;
/// Rows the sink has at the stop, before a second epoch, if any.
const STOP_AT: usize = 130;

/// Where a run stops. Every stop but `Gracefully` is a crash.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stop {
    Gracefully,
    /// After the first epoch's Finalizer, before anything else.
    AfterFinalizer,
    /// Rows after the first epoch, and no marker behind them.
    BeforeMarker,
    /// The second epoch is staged, not committed.
    AfterPrepare,
    /// The second epoch is committed; the source hasn't saved its position.
    BeforeFinalizer,
}

const STOPS: [Stop; 5] = [
    Stop::Gracefully,
    Stop::AfterFinalizer,
    Stop::BeforeMarker,
    Stop::AfterPrepare,
    Stop::BeforeFinalizer,
];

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

/// For each row of the source, the total of its group with all rows up to it.
fn expected() -> Vec<u64> {
    let mut nums = BTreeMap::new();
    let mut total = |row: Row| {
        nums.insert(row.id, (row.k, row.num));
        let group = nums.values().filter(|(k, _)| *k == row.k);
        group.map(|(_, num)| num).sum()
    };
    (0..ROWS as u64).map(|seq| total(row(seq))).collect()
}

fn write_source(dir: &Path) {
    std::fs::create_dir_all(dir.join("src")).unwrap();
    for number in 0..FILES {
        let mut csv = String::from("seq,id,k,num\n");
        for seq in number * ROWS_PER_FILE..(number + 1) * ROWS_PER_FILE {
            let Row { seq, id, k, num } = row(seq as u64);
            csv += &format!("{seq},{id},{k},{num}\n");
        }
        let path = dir.join(format!("src/{number}.csv"));
        std::fs::write(&path, csv).unwrap();
        let modified =
            std::time::SystemTime::now() - Duration::from_secs(60 * (FILES - number) as u64);
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_modified(modified).unwrap();
    }
}

fn yaml(dir: &Path, mode: &str) -> String {
    let path = dir.join("src");
    let path = path.display();
    format!(
        "sources:
  src: {{ type: file, path: {path}/, format: csv, primary_key: seq, mode: {{ type: {mode} }} }}
transforms:
  tokens: {{ type: table, backend_type: memory, primary_key: id, sql: SELECT * FROM src }}
  totals:
    type: table_agg
    sql: SELECT k, sum(num) AS total FROM tokens GROUP BY k
  running:
    type: sql
    primary_key: seq
    sql: SELECT seq, lookup_eq('totals', 'k', k, 'total') AS running FROM tokens
sinks:
  out: {{ type: memory, from: running }}
"
    )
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

/// Whether the source confirmed to the sink that it saved its position.
fn sink_got_finalizer(epoch: u64) -> bool {
    get_memory_sink_results("out")
        .unwrap_or_default()
        .iter()
        .flat_map(|batch| extract_checkpoint_messages(batch.schema().metadata()))
        .any(|message| matches!(message, CheckpointMessage::Finalizer(e) if e.0 == epoch))
}

/// Leaves what the sink got for the test.
fn save_output(dir: &Path) {
    let mut out = std::fs::File::options()
        .create(true)
        .append(true)
        .open(dir.join("out"))
        .unwrap();
    for (seq, running) in sink_rows() {
        writeln!(out, "{seq} {running}").unwrap();
    }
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

async fn stop_at(stop: Stop, database: &MemoryDatabase, dir: &Path) {
    let mut held = Some(database.write_gate.lock().await);
    let rows = |count: usize| move || sink_rows().len() >= count;
    advance_until(database, &mut held, rows(FIRST_EPOCH_AT)).await;
    database.checkpoint_wanted.notify_one();
    advance_until(database, &mut held, || sink_got_finalizer(1)).await;
    if stop != Stop::AfterFinalizer {
        advance_until(database, &mut held, rows(STOP_AT)).await;
    }
    // Held until the abort.
    let mut gates = Vec::new();
    match stop {
        Stop::Gracefully => {
            streamling_core::shutdown::request_shutdown();
            return advance_until(database, &mut held, || false).await;
        }
        Stop::AfterFinalizer | Stop::BeforeMarker => {}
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

/// One run of the pipeline; [`run`] starts it in a process of its own.
#[test]
fn child() {
    let Some(dir) = std::env::var_os(DIR).map(PathBuf::from) else {
        return;
    };
    let mode = std::env::var(MODE).unwrap();
    let stop = std::env::var(STOP).ok().map(|name| {
        let named = |stop: &Stop| format!("{stop:?}") == name;
        STOPS.into_iter().find(named).unwrap()
    });

    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .init();
    let database = MemoryDatabase::of("restart");
    let tables = dir.join("tables").display().to_string();
    let options = [(FILE, tables.as_str())];
    let mut pipeline = pipeline_of("restart", &yaml(&dir, &mode), &options).unwrap();
    pipeline.app_config.state_backend = StateBackendConfig {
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
    pipeline.app_config.record_batch_size = 1;
    // Epochs come from `checkpoint_wanted` only.
    pipeline.app_config.checkpoint_interval_sec = 3600;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let run = pipeline.start();
        let control = async {
            match stop {
                Some(stop) => stop_at(stop, &database, &dir).await,
                // A bounded run ends by itself.
                None if mode == "bounded" => {}
                None => {
                    while sink_rows()
                        .last()
                        .is_none_or(|(seq, _)| *seq + 1 < ROWS as u64)
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    streamling_core::shutdown::request_shutdown();
                }
            }
            std::future::pending().await
        };
        tokio::select! {
            result = run => result.unwrap(),
            () = control => {}
        }
    });
    save_output(&dir);
}

/// Runs the pipeline in `dir` and returns what its sink got, including earlier
/// runs.
fn run(dir: &Path, mode: &str, stop: Option<Stop>) -> Vec<(u64, u64)> {
    run_logged(dir, mode, stop).0
}

/// [`run`], and what it logged.
fn run_logged(dir: &Path, mode: &str, stop: Option<Stop>) -> (Vec<(u64, u64)>, String) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "--nocapture", "table_restart_tests::child"])
        .env(DIR, dir)
        .env(MODE, mode);
    if let Some(stop) = stop {
        command.env(STOP, format!("{stop:?}"));
    }
    let output = command.output().unwrap();
    let crashes = stop.is_some_and(|stop| stop != Stop::Gracefully);
    let ended = match output.status.code() {
        Some(code) => code == 0 && !crashes,
        // Aborted: killed by a signal.
        None => crashes,
    };
    let log = [output.stdout, output.stderr].concat();
    let log = String::from_utf8_lossy(&log).into_owned();
    assert!(ended, "{stop:?}: {}\n{log}", output.status);
    let rows = std::fs::read_to_string(dir.join("out"))
        .unwrap()
        .lines()
        .map(|line| {
            let (seq, running) = line.split_once(' ').unwrap();
            (seq.parse().unwrap(), running.parse().unwrap())
        })
        .collect();
    (rows, log)
}

/// How many rows of the source the tables that a run left behind have taken.
fn rows_in_tables(dir: &Path) -> usize {
    let database = MemoryDatabase::default();
    database.keep_in(&dir.join("tables")).unwrap();
    let rows = database.rows("tokens");
    let seqs = rows.iter().filter_map(|row| {
        let row: serde_json::Value = serde_json::from_str(row).unwrap();
        row["seq"].as_u64()
    });
    seqs.max().unwrap() as usize + 1
}

/// What the sink got from a run that stopped and from the one after it.
struct Restarted {
    before: Vec<(u64, u64)>,
    after: Vec<(u64, u64)>,
    /// The rows of the source the tables had taken at the restart.
    in_tables: usize,
}

impl Restarted {
    fn new(mode: &str, stop: Stop) -> Self {
        let dir = tempfile::tempdir().unwrap();
        write_source(dir.path());
        let before = run(dir.path(), mode, Some(stop));
        assert!(before.len() < ROWS, "{stop:?} was at the end already");
        let in_tables = rows_in_tables(dir.path());
        let mut after = run(dir.path(), mode, None);
        after.drain(..before.len());
        Self {
            before,
            after,
            in_tables,
        }
    }

    /// The first row the source read again.
    fn resumed_at(&self) -> usize {
        self.after[0].0 as usize
    }
}

/// The rows an uninterrupted run doesn't have.
fn wrong(rows: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let expected = expected();
    let wrong = |(seq, running): &&(u64, u64)| expected[*seq as usize] != *running;
    rows.iter().filter(wrong).copied().collect()
}

fn assert_restarts_repeat_the_uninterrupted_run(mode: &str) {
    let dir = tempfile::tempdir().unwrap();
    write_source(dir.path());
    let rows = run(dir.path(), mode, None);
    let totals: Vec<_> = rows.iter().map(|(_, running)| *running).collect();
    assert_eq!(totals, expected());

    for stop in STOPS {
        // Below: the window that is left.
        if stop == Stop::BeforeFinalizer {
            continue;
        }
        let run = Restarted::new(mode, stop);
        assert_eq!(wrong(&run.before), [], "{stop:?}");
        assert_eq!(wrong(&run.after), [], "{stop:?}");
        assert_eq!(run.resumed_at(), run.in_tables, "{stop:?}");
        let after: Vec<_> = run.after.iter().map(|(seq, _)| *seq as usize).collect();
        assert!(after.into_iter().eq(run.in_tables..ROWS), "{stop:?}");
        assert!(run.before.len() >= run.in_tables, "{stop:?} lost rows");
        // A bounded source drains and checkpoints at a stop; a continuous one
        // goes back to the last epoch.
        if (mode, stop) == ("bounded", Stop::Gracefully) {
            assert_eq!(run.before.len(), run.in_tables);
        }
    }
}

#[test]
fn restarts_over_bounded_files_repeat_the_uninterrupted_run() {
    assert_restarts_repeat_the_uninterrupted_run("bounded");
}

#[test]
fn restarts_over_continuous_files_repeat_the_uninterrupted_run() {
    assert_restarts_repeat_the_uninterrupted_run("continuous");
}

/// The window that is left: the tables commit an epoch before the sources save
/// their positions for it. A crash in between replays the epoch's rows into
/// tables that have them already, so the replayed rows see later ones. The
/// tables are right again once the replay is past the epoch.
///
/// Storing the positions in the commit of the tables closes it; then
/// `BeforeFinalizer` belongs in the tests above.
#[test]
fn a_crash_between_the_commit_and_the_saved_position_repeats_an_epoch_with_later_totals() {
    for mode in ["bounded", "continuous"] {
        let run = Restarted::new(mode, Stop::BeforeFinalizer);
        assert_eq!(wrong(&run.before), [], "{mode}");
        assert!(run.before.len() >= run.in_tables, "{mode}");
        let resumed_at = run.resumed_at();
        assert!((FIRST_EPOCH_AT..STOP_AT).contains(&resumed_at), "{mode}");
        let (replayed, rest) = run.after.split_at(run.in_tables - resumed_at);
        assert_ne!(wrong(replayed), [], "{mode}: the window is closed");
        assert_eq!(wrong(rest), [], "{mode}");
        assert_eq!(run.after.last().unwrap().0 as usize, ROWS - 1, "{mode}");
    }
}

/// Only a warning: a crash inside the window above leaves a healthy pipeline in
/// the second state.
#[test]
fn a_restart_warns_if_only_the_tables_or_only_the_source_have_a_checkpoint() {
    for mode in ["bounded", "continuous"] {
        for (lost, warning) in [
            (None, None),
            (
                Some("tables"),
                Some("the tables are empty, but the source resumes from a saved position"),
            ),
            (
                Some("state.db"),
                Some(
                    "the tables hold rows of an earlier run, but the source has no saved position",
                ),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            write_source(dir.path());
            run(dir.path(), mode, Some(Stop::AfterFinalizer));
            if let Some(lost) = lost {
                for file in std::fs::read_dir(dir.path()).unwrap() {
                    let file = file.unwrap();
                    // With the files SQLite keeps beside its database.
                    if file.file_name().to_string_lossy().starts_with(lost) {
                        std::fs::remove_file(file.path()).unwrap();
                    }
                }
            }
            let (_, log) = run_logged(dir.path(), mode, None);
            match warning {
                Some(warning) => assert!(log.contains(warning), "{mode}, no {lost:?}: {log}"),
                None => assert!(!log.contains("don't match"), "{mode}: {log}"),
            }
        }
    }
}
