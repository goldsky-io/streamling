//! `table` transform e2e tests, on the `in_memory` backend, and restarts on the
//! durable `file_tables` of the example plugin. The scenarios live in
//! `streamling_e2e::table_scenarios`, so a table backend plugin runs them too.

#![cfg(unix)]

use streamling_e2e::table_scenarios::{self, CrashIn, TableBackend};
use streamling_e2e::{build_basic_example_plugin, TestContext};

#[tokio::test]
async fn test_table_output_to_postgres() {
    table_scenarios::table_output_to_postgres(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_without_readers_commits_offsets() {
    table_scenarios::table_without_readers_commits_offsets(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_lookup_eq_reads_the_table() {
    table_scenarios::lookup_eq_reads_the_table(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_lookups_read_a_composite_key_table() {
    table_scenarios::lookups_read_a_composite_key_table(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_window_evicts_rows_outside_it() {
    table_scenarios::table_window_evicts_rows_outside_it(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_agg_sliding_window() {
    table_scenarios::table_agg_sliding_window(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_watermark_window_backfill() {
    table_scenarios::table_watermark_window_backfill(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_read_by_two_consumers_at_once() {
    table_scenarios::table_read_by_two_consumers_at_once(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_lookup_eq_self_join_never_misses() {
    table_scenarios::lookup_eq_self_join_never_misses(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_lookup_eq_self_join_never_misses_across_partitions() {
    table_scenarios::lookup_eq_self_join_never_misses_across_partitions(&TableBackend::in_memory())
        .await;
}

#[tokio::test]
async fn test_table_agg_across_partitions() {
    table_scenarios::table_agg_across_partitions(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_reads_a_sql_transform() {
    table_scenarios::table_reads_a_sql_transform(&TableBackend::in_memory()).await;
}

#[tokio::test]
async fn test_table_over_a_filtered_source() {
    table_scenarios::table_over_a_filtered_source(&TableBackend::in_memory()).await;
}

/// The example plugin's durable backend.
async fn file_tables() -> TableBackend {
    fn env(ctx: &TestContext) -> Vec<(String, String)> {
        let file = ctx.temp_dir.path().join("tables");
        vec![(
            "STREAMLING__TABLE__BACKENDS__FILE_TABLES__FILE".to_string(),
            file.display().to_string(),
        )]
    }
    let plugin = build_basic_example_plugin().await;
    TableBackend::plugin(&["backend_type: file_tables"], env).library(plugin)
}

const CRASH: &str = "STREAMLING__TABLE__BACKENDS__FILE_TABLES__CRASH";

#[tokio::test]
async fn test_a_graceful_restart_repeats_the_uninterrupted_run() {
    table_scenarios::a_restart_repeats_the_uninterrupted_run(&file_tables().await, None).await;
}

/// Every table is staged and every sink acked, but the epoch isn't committed.
#[tokio::test]
async fn test_a_crash_before_a_commit_repeats_the_uninterrupted_run() {
    let crash = Some((CRASH, "prepared:3"));
    table_scenarios::a_restart_repeats_the_uninterrupted_run(&file_tables().await, crash).await;
}

/// The epoch is committed, but no source has saved its position elsewhere.
#[tokio::test]
async fn test_a_crash_after_a_commit_repeats_the_uninterrupted_run() {
    let crash = Some((CRASH, "committed:3"));
    table_scenarios::a_restart_repeats_the_uninterrupted_run(&file_tables().await, crash).await;
}

async fn crash_over_clickhouse(crash: &str, crash_in: CrashIn) {
    table_scenarios::a_restart_over_clickhouse_repeats_the_uninterrupted_run(
        &file_tables().await,
        (CRASH, crash),
        crash_in,
    )
    .await;
}

#[tokio::test]
async fn test_a_crash_over_clickhouse_repeats_the_uninterrupted_run() {
    for crash in ["prepared:2", "committed:2"] {
        crash_over_clickhouse(crash, CrashIn::ClickHouse).await;
    }
}

#[tokio::test]
async fn test_a_crash_in_the_backfill_of_a_hybrid_repeats_the_uninterrupted_run() {
    crash_over_clickhouse("committed:2", CrashIn::Backfill).await;
}

#[tokio::test]
async fn test_a_crash_after_the_backfill_of_a_hybrid_repeats_the_uninterrupted_run() {
    crash_over_clickhouse("committed:3", CrashIn::Live).await;
}
