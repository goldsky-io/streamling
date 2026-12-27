//! Runs table-free pipelines to their end: a scan that waits for a reader the
//! optimizer pruned never ends, and one that misses a reader loses its rows.

use crate::table_restart_tests::sink_json;
use crate::table_tests::{csv_source_of, in_a_child_process, pipeline_of};
use std::time::Duration;

/// Runs `transforms_and_sinks` over the bounded sources `src`, `two` and `b-1`,
/// each with the ids 0 to 3, and returns the ids that each of `sinks` got.
fn ids(test: &str, transforms_and_sinks: &str, sinks: &[&str]) -> Option<Vec<Vec<u64>>> {
    if !in_a_child_process(&format!("scan_sharing_tests::{test}")) {
        return None;
    }
    let rows: Vec<String> = (0..4).map(|id| format!("{id},{id}")).collect();
    let yaml = format!(
        "sources:\n{}{}{}{transforms_and_sinks}",
        csv_source_of(&rows),
        csv_source_of(&rows).replace("  src:", "  two:"),
        csv_source_of(&rows).replace("  src:", "  b-1:"),
    );
    let pipeline = pipeline_of("scan_sharing", &yaml, &[]).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ended = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), pipeline.start()).await });
    runtime.shutdown_background();
    ended.expect("the pipeline must end").unwrap();
    let ids_of = |sink: &&str| {
        let id = |row: &String| {
            let row: serde_json::Value = serde_json::from_str(row).unwrap();
            row["id"].as_u64().unwrap()
        };
        let mut ids: Vec<u64> = sink_json(sink).iter().map(id).collect();
        ids.sort_unstable();
        ids
    };
    Some(sinks.iter().map(ids_of).collect())
}

/// A transform `name` of `sql` and a memory sink `<name>_out` for each.
fn transforms(transforms: &[(&str, &str)]) -> String {
    let mut yaml = "transforms:\n".to_string();
    for (name, sql) in transforms {
        yaml += &format!("  {name}:\n    type: sql\n    primary_key: id\n    sql: {sql}\n");
    }
    yaml += "sinks:\n";
    for (name, _) in transforms {
        yaml += &format!("  {name}_out: {{ type: memory, from: {name} }}\n");
    }
    yaml
}

const ALL: [u64; 4] = [0, 1, 2, 3];
const TWICE: [u64; 8] = [0, 0, 1, 1, 2, 2, 3, 3];

#[test]
fn a_pruned_branch_of_a_cte_is_no_reader() {
    let yaml = transforms(&[(
        "t",
        "WITH legs AS (SELECT 'debit' AS leg, * FROM src UNION ALL SELECT 'credit' AS leg, * FROM src) SELECT * FROM legs WHERE leg = 'debit'",
    )]);
    let yaml = yaml + "  two_out: { type: memory, from: two }\n";
    let Some(ids) = ids(
        "a_pruned_branch_of_a_cte_is_no_reader",
        &yaml,
        &["t_out", "two_out"],
    ) else {
        return;
    };
    assert_eq!(ids, [ALL, ALL]);
}

#[test]
fn a_pruned_branch_of_a_cte_leaves_its_source_to_another_sink() {
    let yaml = transforms(&[(
        "t",
        "WITH legs AS (SELECT 'debit' AS leg, * FROM src UNION ALL SELECT 'credit' AS leg, * FROM two) SELECT * FROM legs WHERE leg = 'debit'",
    )]);
    let yaml = yaml + "  two_out: { type: memory, from: two }\n";
    let Some(ids) = ids(
        "a_pruned_branch_of_a_cte_leaves_its_source_to_another_sink",
        &yaml,
        &["t_out", "two_out"],
    ) else {
        return;
    };
    assert_eq!(ids, [ALL, ALL]);
}

#[test]
fn a_branch_without_rows_is_no_reader() {
    let yaml = transforms(&[(
        "t",
        "SELECT * FROM src UNION ALL SELECT * FROM src WHERE false",
    )]);
    let Some(ids) = ids("a_branch_without_rows_is_no_reader", &yaml, &["t_out"]) else {
        return;
    };
    assert_eq!(ids, [ALL]);
}

/// `two` has two readers in the SQL and none in the plans, and `src` none but
/// a transform that only a pruned branch reads.
#[test]
fn a_source_without_readers_does_not_hold_the_pipeline() {
    let yaml = transforms(&[
        ("a", "SELECT * FROM two WHERE false"),
        ("b", "SELECT * FROM two WHERE false"),
    ]);
    let yaml = yaml.replace(
        "sinks:\n",
        "  c:\n    type: sql\n    primary_key: id\n    sql: SELECT * FROM src\n  d:\n    type: sql\n    primary_key: id\n    sql: SELECT * FROM src UNION ALL SELECT * FROM c WHERE false\nsinks:\n  d_out: { type: memory, from: d }\n",
    );
    let Some(ids) = ids(
        "a_source_without_readers_does_not_hold_the_pipeline",
        &yaml,
        &["a_out", "b_out", "d_out"],
    ) else {
        return;
    };
    assert_eq!(ids, [vec![], vec![], ALL.to_vec()]);
}

#[test]
fn a_source_read_twice_in_a_cte_sends_its_rows_to_both() {
    let yaml = transforms(&[
        (
            "t",
            "WITH x AS (SELECT * FROM src UNION ALL SELECT * FROM src) SELECT * FROM x",
        ),
        ("other", "SELECT * FROM src"),
    ]);
    let Some(ids) = ids(
        "a_source_read_twice_in_a_cte_sends_its_rows_to_both",
        &yaml,
        &["t_out", "other_out"],
    ) else {
        return;
    };
    assert_eq!(ids, [TWICE.to_vec(), ALL.to_vec()]);
}

/// Each use of the CTE scans the source again.
#[test]
fn a_cte_read_twice_sends_its_rows_to_both() {
    let yaml = transforms(&[(
        "t",
        "WITH x AS (SELECT * FROM src) SELECT * FROM x UNION ALL SELECT * FROM x",
    )]);
    let Some(ids) = ids("a_cte_read_twice_sends_its_rows_to_both", &yaml, &["t_out"]) else {
        return;
    };
    assert_eq!(ids, [TWICE]);
}

#[test]
fn a_quoted_name_is_a_reader() {
    let yaml = transforms(&[
        ("a", "SELECT * FROM src UNION ALL SELECT * FROM \"b-1\""),
        ("b", "SELECT * FROM src UNION ALL SELECT * FROM \"src\""),
    ]);
    let yaml = yaml + "  b_1_out: { type: memory, from: b-1 }\n";
    let Some(ids) = ids(
        "a_quoted_name_is_a_reader",
        &yaml,
        &["a_out", "b_out", "b_1_out"],
    ) else {
        return;
    };
    assert_eq!(ids, [TWICE.to_vec(), TWICE.to_vec(), ALL.to_vec()]);
}

/// A transform is shared like a source.
#[test]
fn a_transform_read_by_a_pruned_branch_ends() {
    let yaml = transforms(&[
        ("base", "SELECT * FROM src"),
        (
            "t",
            "SELECT * FROM base UNION ALL SELECT * FROM base WHERE false UNION ALL SELECT * FROM base",
        ),
    ]);
    let Some(ids) = ids(
        "a_transform_read_by_a_pruned_branch_ends",
        &yaml,
        &["base_out", "t_out"],
    ) else {
        return;
    };
    assert_eq!(ids, [ALL.to_vec(), TWICE.to_vec()]);
}
