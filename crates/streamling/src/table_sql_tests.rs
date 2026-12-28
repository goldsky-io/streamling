//! A table has the rows that a SQL transform gives for the same SQL.

use crate::table_restart_tests::sink_json;
use crate::table_tests::{csv_source_of, in_a_child_process, in_child_processes, pipeline_of};
use std::time::Duration;

/// `num` is 1, 2, 3 and 7 for the ids 1 to 4, and the wide decimal `v` is `num`
/// up to 2, else null.
const NUMBERS: &str = "SELECT id, num, CAST(num AS VARCHAR) AS s,
    CASE WHEN num > 2 THEN NULL ELSE CAST(num AS DECIMAL(78, 0)) END AS v,
    CAST(num AS DECIMAL(80, 3)) AS w FROM src";

/// Queries of `id` and `x`, and the `x` of every id they give.
const QUERIES: &[(&str, &str)] = &[
    ("SELECT id, v AS x FROM numbers", "1:1 2:2 3:null 4:null"),
    (
        "SELECT id, CAST(v AS VARCHAR) AS x FROM numbers",
        "1:1 2:2 3:null 4:null",
    ),
    (
        "SELECT id, CAST(v AS DOUBLE) AS x FROM numbers",
        "1:1.0 2:2.0 3:null 4:null",
    ),
    (
        "SELECT id, CAST(v AS BIGINT) AS x FROM numbers",
        "1:1 2:2 3:null 4:null",
    ),
    (
        "SELECT id, CAST(CAST(num AS DECIMAL(78, 0)) AS VARCHAR) AS x FROM numbers",
        "1:1 2:2 3:3 4:7",
    ),
    (
        "SELECT id, CAST(v * 2 AS VARCHAR) AS x FROM numbers",
        "1:2 2:4 3:null 4:null",
    ),
    (
        "SELECT id, v + 1 AS x FROM numbers",
        "1:2 2:3 3:null 4:null",
    ),
    (
        "SELECT id, w + v AS x FROM numbers",
        "1:2.000 2:4.000 3:null 4:null",
    ),
    (
        "SELECT id, v > 1 AS x FROM numbers",
        "1:false 2:true 3:null 4:null",
    ),
    (
        "SELECT id, v = w AS x FROM numbers",
        "1:true 2:true 3:null 4:null",
    ),
    (
        "SELECT id, coalesce(v, 0) AS x FROM numbers",
        "1:1 2:2 3:0 4:0",
    ),
    (
        "SELECT id, coalesce(v, v) AS x FROM numbers",
        "1:1 2:2 3:null 4:null",
    ),
    (
        "SELECT id, coalesce(v, w) AS x FROM numbers",
        "1:1.000 2:2.000 3:3.000 4:7.000",
    ),
    ("SELECT id, nvl(v, 0) AS x FROM numbers", "1:1 2:2 3:0 4:0"),
    (
        "SELECT id, ifnull(v, 0) AS x FROM numbers",
        "1:1 2:2 3:0 4:0",
    ),
    (
        "SELECT id, nullif(v, 2) AS x FROM numbers",
        "1:1 2:null 3:null 4:null",
    ),
    (
        "SELECT id, CASE WHEN v IS NULL THEN 0 ELSE v END AS x FROM numbers",
        "1:1 2:2 3:0 4:0",
    ),
    (
        "SELECT id, CASE WHEN num = 1 THEN 1.5 ELSE v END AS x FROM numbers",
        "1:1.5 2:2.0 3:null 4:null",
    ),
    (
        "SELECT id, CASE WHEN num > 1 THEN NULL ELSE v END AS x FROM numbers",
        "1:1 2:null 3:null 4:null",
    ),
    (
        "SELECT id, CASE s WHEN '1' THEN 0 ELSE v END AS x FROM numbers",
        "1:0 2:2 3:null 4:null",
    ),
    (
        "SELECT id, arrow_cast(num, 'Utf8') AS x FROM numbers",
        "1:1 2:2 3:3 4:7",
    ),
    ("SELECT id, s AS x FROM numbers WHERE v > 1", "2:2"),
    ("SELECT id, s AS x FROM numbers WHERE v IN (1, 5)", "1:1"),
    (
        "SELECT id, s AS x FROM numbers WHERE num = 1 OR v = 2",
        "1:1 2:2",
    ),
    (
        "SELECT id, s AS x FROM numbers WHERE coalesce(v, 5) > 1",
        "2:2 3:3 4:7",
    ),
    (
        "SELECT id, s AS x FROM numbers WHERE CAST(v AS VARCHAR) = '2'",
        "2:2",
    ),
    (
        "SELECT id, s AS x FROM numbers WHERE CASE WHEN v IS NULL THEN 9 ELSE v END > 5",
        "3:3 4:7",
    ),
    (
        "SELECT n.id, n.v AS x FROM numbers AS n WHERE n.num > 1",
        "2:2 3:null 4:null",
    ),
    (
        "SELECT id, CAST(y AS VARCHAR) AS x
         FROM (SELECT id, v * 2 AS y, _gs_op FROM numbers WHERE num > 1) WHERE y > 2",
        "2:4",
    ),
    (
        "WITH doubled AS (SELECT id, num, v * 2 AS v, _gs_op FROM numbers WHERE num < 3),
              more AS (SELECT id, v + num AS v, v AS before, _gs_op FROM doubled)
         SELECT id, coalesce(v, 0) - before AS x FROM more WHERE before IS NOT NULL",
        "1:1 2:2",
    ),
    (
        "SELECT id, x FROM (SELECT id, num AS x, _gs_op FROM numbers) WHERE false",
        "",
    ),
    // The source itself, whose scan would take over columns and filters.
    (
        "SELECT id, num * num AS x FROM src WHERE num > 1",
        "2:4 3:9 4:49",
    ),
    (
        "SELECT id, x FROM (SELECT num AS x, _gs_op, id FROM src) WHERE x <> 2",
        "1:1 3:3 4:7",
    ),
    (
        "SELECT id, coalesce(CAST(num AS DECIMAL(78, 0)), 0) AS x FROM src",
        "1:1 2:2 3:3 4:7",
    ),
];

fn run_to_the_end(yaml: &str) {
    let pipeline = pipeline_of("table_sql", yaml, &[]).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ended = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(60), pipeline.start()).await });
    runtime.shutdown_background();
    ended.expect("the pipeline must end").unwrap();
}

/// A pipeline has a few of the queries at a time.
const QUERIES_PER_RUN: usize = 8;

#[test]
fn a_table_has_the_rows_of_the_same_sql_transform() {
    let runs: Vec<_> = QUERIES.chunks(QUERIES_PER_RUN).collect();
    let test = "table_sql_tests::a_table_has_the_rows_of_the_same_sql_transform";
    let Some(run) = in_child_processes(test, runs.len()) else {
        return;
    };

    let node = |name: String, kind: &str, sql: &str| {
        let sql = sql.replace('\n', " ");
        format!("  {name}:\n    {kind}\n    primary_key: id\n    sql: \"{sql}\"\n")
    };
    let table = "type: table\n    backend_type: in_memory";
    let mut transforms = node("numbers".into(), "type: sql", NUMBERS);
    let mut sinks = String::new();
    for (i, (sql, _)) in runs[run].iter().enumerate() {
        for (name, kind) in [("sql", "type: sql"), ("table", table)] {
            transforms += &node(format!("{name}{i}"), kind, sql);
            let text = format!("SELECT id, CAST(x AS VARCHAR) AS x FROM {name}{i}");
            transforms += &node(format!("{name}{i}_text"), "type: sql", &text);
            for node in [format!("{name}{i}"), format!("{name}{i}_text")] {
                sinks += &format!("  {node}_out: {{ type: memory, from: {node} }}\n");
            }
        }
    }
    let rows = ["1,1", "2,2", "3,3", "4,7"].map(str::to_owned);
    let yaml = format!(
        "sources:\n{}transforms:\n{transforms}sinks:\n{sinks}",
        csv_source_of(&rows)
    );

    run_to_the_end(&yaml);

    let mut wrong = vec![];
    for (i, (sql, expected)) in runs[run].iter().enumerate() {
        let of_sql = sink_json(&format!("sql{i}_out"));
        let of_table = sink_json(&format!("table{i}_out"));
        if of_sql != of_table {
            wrong.push(format!("{sql}\n  sql: {of_sql:?}\n  table: {of_table:?}"));
        }
        for name in ["sql", "table"] {
            let rows = sink_json(&format!("{name}{i}_text_out"));
            let rows = rows.iter().map(|row| {
                let row: serde_json::Value = serde_json::from_str(row).unwrap();
                format!("{}:{}", row["id"], row["x"].as_str().unwrap_or("null"))
            });
            let rows = rows.collect::<Vec<_>>().join(" ");
            if rows != *expected {
                wrong.push(format!("{sql}\n  read from the {name}: {rows}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// It has a reader of its own, whose rows no table has applied.
#[test]
fn a_subquery_evaluates_the_sql_of_a_table() {
    if !in_a_child_process("table_sql_tests::a_subquery_evaluates_the_sql_of_a_table") {
        return;
    }
    let rows = ["1,1", "2,2", "3,3"].map(str::to_owned);
    let largest = "(SELECT num FROM tens WHERE num > 20 LIMIT 1)";
    run_to_the_end(&format!(
        "sources:\n{}transforms:\n  \
         tens: {{ type: table, backend_type: in_memory, primary_key: id, \
         sql: \"SELECT id, num * 10 AS num FROM src\" }}\n  \
         out: {{ type: sql, primary_key: id, \
         sql: \"SELECT id, num, {largest} AS largest FROM tens\" }}\n\
         sinks:\n  memory: {{ type: memory, from: out }}\n",
        csv_source_of(&rows)
    ));
    let rows = [1, 2, 3].map(|id| {
        let num = id * 10;
        format!(r#"{{"id":{id},"num":{num},"largest":30,"_gs_op":"i"}}"#)
    });
    assert_eq!(sink_json("memory"), rows);
}
