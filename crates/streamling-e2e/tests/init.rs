//! Exercise the offline quickstart with the real CLI and print sink.

mod common;

use std::fs;
use std::path::Path;
use std::process::Output;
use std::time::Duration;
use streamling_e2e::PrintSinkOutput;
use tokio::process::Command;

async fn run(directory: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(common::find_streamling_binary());
    command.current_dir(directory).args(args).kill_on_drop(true);
    // Use the generated project config even if the caller has a pipeline configured.
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("STREAMLING__") {
            command.env_remove(key);
        }
    }
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        command.env("RUST_LOG", "info").output(),
    )
    .await
    .expect("the bounded example should finish on its own")
    .unwrap();
    assert!(
        output.status.success(),
        "{args:?} failed: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[tokio::test]
async fn init_validates_runs_and_replays_after_editing_sql() {
    let project = tempfile::tempdir().unwrap();
    let dir = project.path();
    let init = run(dir, &["init"]).await;
    assert!(String::from_utf8_lossy(&init.stdout).contains("streamling pipeline.yaml"));

    let validation = run(dir, &["pipeline.yaml", "--validate"]).await;
    let json: serde_json::Value = serde_json::from_slice(&validation.stdout).unwrap();
    assert_eq!(json["is_valid"], true);

    let first = run(dir, &["pipeline.yaml"]).await;
    let rows = PrintSinkOutput::parse(&String::from_utf8_lossy(&first.stderr));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.rows()[0].data["amount"], 1500);
    assert_eq!(rows.rows()[1].data["amount"], 2500);

    let pipeline = dir.join("pipeline.yaml");
    let sql = fs::read_to_string(&pipeline).unwrap();
    fs::write(&pipeline, sql.replace("amount > 1000", "amount > 2000")).unwrap();
    let second = run(dir, &["pipeline.yaml"]).await;
    let rows = PrintSinkOutput::parse(&String::from_utf8_lossy(&second.stderr));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.rows()[0].data["amount"], 2500);

    // A pre-existing pipeline named "init" still runs as a pipeline.
    fs::rename(pipeline, dir.join("init")).unwrap();
    let legacy = run(dir, &["init"]).await;
    assert_eq!(
        PrintSinkOutput::parse(&String::from_utf8_lossy(&legacy.stderr)).len(),
        1
    );
}
