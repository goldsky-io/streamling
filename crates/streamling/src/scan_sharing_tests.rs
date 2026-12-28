//! Runs pipelines to their end: a scan that waits for a reader the optimizer
//! pruned never ends, and one that misses a reader loses its rows.

use crate::table_restart_tests::sink_json;
use crate::table_tests::{csv_source_of, in_a_child_process, in_child_processes, pipeline_of};
use std::collections::HashSet;
use std::time::Duration;
use streamling_plugin::table_store::testing::MemoryDatabase;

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
    run(&yaml);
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

fn run(yaml: &str) {
    let pipeline = pipeline_of("scan_sharing", yaml, &[]).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ended = runtime
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), pipeline.start()).await });
    runtime.shutdown_background();
    ended.expect("the pipeline must end").unwrap();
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

/// `id`, `num` and `leg`, which is empty for a row without one.
type Row = (u64, u64, String);

fn sorted(rows: impl IntoIterator<Item = String>) -> Vec<Row> {
    let parse = |row: String| {
        let row: serde_json::Value = serde_json::from_str(&row).unwrap();
        (
            row["id"].as_u64().unwrap(),
            row["num"].as_u64().unwrap(),
            row["leg"].as_str().unwrap_or_default().to_string(),
        )
    };
    let mut rows: Vec<Row> = rows.into_iter().map(parse).collect();
    rows.sort_unstable();
    rows
}

/// A pipeline over `src` with the ids 0 to 63 and `two` with 100 to 163, and
/// what its memory sinks and its tables on the durable backend get.
struct Pipeline {
    /// Of each transform, the name and the fields.
    transforms: Vec<(String, String)>,
    /// `<node>_out`, with the rows of the node.
    sinks: Vec<(String, Vec<Row>)>,
    tables: Vec<(String, Vec<Row>)>,
}

const SOURCES: [(&str, u64); 2] = [("src", 0), ("two", 100)];

fn source_rows(first: u64, leg: &str) -> Vec<Row> {
    let ids = first..first + 64;
    ids.map(|id| (id, id % 5, leg.to_string())).collect()
}

fn src(leg: &str) -> Vec<Row> {
    source_rows(0, leg)
}

fn two(leg: &str) -> Vec<Row> {
    source_rows(100, leg)
}

impl Pipeline {
    fn new<'a>(transforms: impl IntoIterator<Item = (&'a str, String)>) -> Self {
        let transforms = transforms.into_iter();
        Self {
            transforms: transforms.map(|(name, f)| (name.to_string(), f)).collect(),
            sinks: vec![],
            tables: vec![],
        }
    }

    fn sink(mut self, node: &str, rows: Vec<Row>) -> Self {
        self.sinks.push((node.to_string(), rows));
        self
    }

    fn table(mut self, name: &str, rows: Vec<Row>) -> Self {
        self.tables.push((name.to_string(), rows));
        self
    }

    fn yaml(&self) -> String {
        let mut yaml = "transforms:\n".to_string();
        for (name, fields) in &self.transforms {
            yaml += &format!("  {name}: {{ {fields} }}\n");
        }
        yaml += "sinks:\n";
        for (node, _) in &self.sinks {
            yaml += &format!("  {node}_out: {{ type: memory, from: {node} }}\n");
        }
        let mut sources = "sources:\n".to_string();
        for (source, first) in SOURCES {
            if yaml.contains(&format!("FROM {source}")) {
                let rows = source_rows(first, "");
                let rows: Vec<String> = rows
                    .iter()
                    .map(|row| format!("{},{}", row.0, row.1))
                    .collect();
                sources += &csv_source_of(&rows).replace("  src:", &format!("  {source}:"));
            }
        }
        format!("{sources}{yaml}")
    }

    fn check(&self) {
        let yaml = self.yaml();
        run(&yaml);
        let compare = |node: &str, got: Vec<Row>, rows: &[Row]| {
            let mut rows = rows.to_vec();
            rows.sort_unstable();
            assert!(
                got == rows,
                "{node} got {got:?}\ninstead of {rows:?}\n{yaml}"
            );
        };
        for (node, rows) in &self.sinks {
            compare(node, sorted(sink_json(&format!("{node}_out"))), rows);
        }
        let database = MemoryDatabase::of("scan_sharing");
        for (table, rows) in &self.tables {
            compare(table, sorted(database.rows(table)), rows);
        }
    }
}

/// Runs `pipelines`, each in a process of its own.
fn check(test: &str, pipelines: &[Pipeline]) {
    let test = format!("scan_sharing_tests::{test}");
    if let Some(run) = in_child_processes(&test, pipelines.len()) {
        pipelines[run].check();
    }
}

fn sql(sql: impl AsRef<str>) -> String {
    format!("type: sql, primary_key: id, sql: \"{}\"", sql.as_ref())
}

fn table(backend: &str, sql: &str) -> String {
    format!("type: table, primary_key: id, backend_type: {backend}, sql: \"{sql}\"")
}

/// The rows of `legs`, node and tag of each, that have the tag `tag`.
fn tagged(legs: [(&str, &str); 2], tag: &str) -> String {
    let [first, second] =
        legs.map(|(node, leg)| format!("SELECT id, num, '{leg}' AS leg FROM {node}"));
    sql(format!(
        "WITH legs AS ({first} UNION ALL {second}) SELECT * FROM legs WHERE leg = '{tag}'"
    ))
}

/// A predicate on a tag has no columns left once it is inside a branch, and
/// DataFusion pushes such a predicate below an extension node.
#[test]
fn a_tag_prunes_one_reader_of_a_transform() {
    let mut pipelines = vec![];
    for legs in [
        [("t", "debit"), ("t", "credit")],
        [("t", "credit"), ("t", "debit")],
    ] {
        let transforms = || {
            [
                ("t", sql("SELECT * FROM src WHERE id >= 0")),
                ("debits", tagged(legs, "debit")),
            ]
        };
        pipelines.push(Pipeline::new(transforms()).sink("debits", src("debit")));
        pipelines.push(
            Pipeline::new(transforms())
                .sink("debits", src("debit"))
                .sink("t", src("")),
        );
    }
    check("a_tag_prunes_one_reader_of_a_transform", &pipelines);
}

#[test]
fn a_tag_prunes_one_of_two_chains() {
    let chains = || {
        [
            ("eth", sql("SELECT * FROM src WHERE id >= 0")),
            ("base", sql("SELECT * FROM two WHERE id >= 0")),
        ]
    };
    let legs = [("eth", "eth"), ("base", "base")];
    let one = [("eth_leg", tagged(legs, "eth"))];
    let both = [
        ("eth_leg", tagged(legs, "eth")),
        ("base_leg", tagged(legs, "base")),
    ];
    let pipelines = [
        Pipeline::new(chains().into_iter().chain(one))
            .sink("eth_leg", src("eth"))
            .sink("eth", src(""))
            .sink("base", two("")),
        Pipeline::new(chains().into_iter().chain(both))
            .sink("eth_leg", src("eth"))
            .sink("base_leg", two("base")),
    ];
    check("a_tag_prunes_one_of_two_chains", &pipelines);
}

/// `random()` is in `[0, 1)`, which the optimizer doesn't know.
#[test]
fn a_volatile_predicate_filters_one_reader_of_a_transform() {
    let pipeline = Pipeline::new([
        ("t", sql("SELECT * FROM src WHERE id >= 0")),
        ("none", sql("SELECT * FROM t WHERE random() < 0")),
        ("all", sql("SELECT * FROM t WHERE random() >= 0")),
    ]);
    let pipeline = pipeline
        .sink("t", src(""))
        .sink("none", vec![])
        .sink("all", src(""));
    let test = "a_volatile_predicate_filters_one_reader_of_a_transform";
    check(test, &[pipeline]);
}

#[test]
fn a_tag_prunes_one_reader_of_a_table() {
    let tables = |backend: &str| {
        [
            ("eth", table(backend, "SELECT id, num FROM src")),
            ("base", table(backend, "SELECT id, num FROM two")),
            ("eth_leg", tagged([("eth", "eth"), ("base", "base")], "eth")),
        ]
    };
    let pipelines = [
        Pipeline::new(tables("in_memory"))
            .sink("eth_leg", src("eth"))
            .sink("base", two("")),
        Pipeline::new(tables("memory"))
            .sink("eth_leg", src("eth"))
            .table("eth", src(""))
            .table("base", two("")),
        Pipeline::new(tables("memory"))
            .sink("eth_leg", src("eth"))
            .sink("eth", src(""))
            .sink("base", two(""))
            .table("eth", src(""))
            .table("base", two("")),
    ];
    check("a_tag_prunes_one_reader_of_a_table", &pipelines);
}

/// Planning a transform once for each path to it would take minutes.
#[test]
fn a_chain_of_transforms_that_read_the_last_one_twice_ends() {
    let names: Vec<String> = (0..16).map(|number| format!("t{number}")).collect();
    let mut last = "src";
    let mut transforms = vec![];
    for name in &names {
        transforms.push((name.as_str(), tagged([(last, "a"), (last, "b")], "a")));
        last = name;
    }
    let pipeline = Pipeline::new(transforms).sink(last, src("a"));
    let test = "a_chain_of_transforms_that_read_the_last_one_twice_ends";
    check(test, &[pipeline]);
}

/// The rows of a batch are applied to a table once, so an exchange inside its
/// plan would send some of them on without.
#[test]
fn a_parallel_transform_reads_a_table() {
    let even = |node: &str, parallelism: usize| {
        let sql = sql(format!("SELECT * FROM {node} WHERE num % 2 = 0"));
        format!("{sql}, parallelism: {parallelism}")
    };
    let evens = |rows: Vec<Row>| rows.into_iter().filter(|row| row.1 % 2 == 0).collect();
    let evens: Vec<Row> = evens(src(""));
    let t = || {
        (
            "t",
            table("memory", "SELECT id, num FROM src WHERE num >= 0"),
        )
    };
    let between = ("between", sql("SELECT id, num FROM t WHERE id >= 0"));
    let second = ("second", table("memory", "SELECT id, num FROM t"));
    let union = "SELECT id, num FROM t UNION ALL SELECT id, num FROM two";
    let union = ("u", format!("{}, parallelism: 2", sql(union)));
    let pipelines = [
        Pipeline::new([t(), ("u", even("t", 2))]).sink("u", evens.clone()),
        Pipeline::new([t(), between, ("u", even("between", 2))]).sink("u", evens.clone()),
        Pipeline::new([t(), ("u", even("t", 2)), ("v", even("t", 3))])
            .sink("u", evens.clone())
            .sink("v", evens.clone()),
        Pipeline::new([t(), second, ("u", even("second", 2))])
            .sink("u", evens)
            .table("second", src("")),
        Pipeline::new([t(), union]).sink("u", [src(""), two("")].concat()),
    ];
    let pipelines = pipelines.map(|pipeline| pipeline.table("t", src("")));
    check("a_parallel_transform_reads_a_table", &pipelines);
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005);
        self.0 = self.0.wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % limit
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())]
    }
}

/// A predicate and which rows it keeps.
type Predicate = (&'static str, fn(&Row) -> bool);

const PREDICATES: [Predicate; 5] = [
    ("num >= 0", |_| true),
    ("num % 2 = 0", |row| row.1 % 2 == 0),
    ("false", |_| false),
    ("random() < 0", |_| false),
    ("random() >= 0", |_| true),
];

/// Random transforms and tables that read each other, some by a branch without
/// rows. What each has to yield is worked out here, along with its SQL.
fn random_pipeline(seed: u64) -> Pipeline {
    let mut random = Random(seed);
    let backend = random.pick(&["memory", "in_memory"]);
    let mut nodes: Vec<(String, Vec<Row>)> = SOURCES
        .map(|(name, first)| (name.to_string(), source_rows(first, "")))
        .into();
    let mut read = vec![false; SOURCES.len()];
    let mut pipeline = Pipeline::new([]);
    for number in 0..3 + random.below(4) {
        let name = format!("t{number}");
        let (mut legs, mut rows) = (vec![], vec![]);
        // The SQL of a table has a single `SELECT`.
        let is_table = random.below(3) == 0;
        for _ in 0..if is_table { 1 } else { 1 + random.below(3) } {
            let mut node = random.below(nodes.len());
            if nodes[node].1.len() > 256 {
                node = random.below(SOURCES.len());
            }
            read[node] = true;
            let (from, from_rows) = &nodes[node];
            let (predicate, keeps) = random.pick(&PREDICATES);
            let mut leg_rows: Vec<Row> = from_rows.iter().filter(|r| keeps(r)).cloned().collect();
            let leg = if node < SOURCES.len() || random.below(2) == 0 {
                let tag = random.pick(&["a", "b"]);
                leg_rows.iter_mut().for_each(|row| row.2 = tag.to_string());
                format!("'{tag}' AS leg")
            } else {
                "leg".to_string()
            };
            legs.push(format!(
                "SELECT id, num, {leg}, _gs_op FROM {from} WHERE {predicate}"
            ));
            rows.extend(leg_rows);
        }
        let legs = legs.join(" UNION ALL ");
        let tag = random.pick(&["a", "b"]);
        let tagged: Vec<Row> = rows.iter().filter(|row| row.2 == tag).cloned().collect();
        let shape = if is_table { 0 } else { random.below(4) };
        let (query, rows) = match shape {
            0 => (legs, rows),
            1 => (
                format!("WITH legs AS ({legs}) SELECT * FROM legs WHERE leg = '{tag}'"),
                tagged,
            ),
            2 => (
                format!("SELECT * FROM ({legs}) AS legs WHERE leg = '{tag}'"),
                tagged,
            ),
            _ => (
                format!(
                    "WITH legs AS ({legs}) SELECT * FROM legs WHERE leg = '{tag}' UNION ALL SELECT * FROM legs"
                ),
                [tagged, rows].concat(),
            ),
        };
        // It keeps one row of an id.
        let ids: HashSet<u64> = rows.iter().map(|row| row.0).collect();
        let fields = if is_table && ids.len() == rows.len() {
            if backend == "memory" {
                pipeline = pipeline.table(&name, rows.clone());
            }
            table(backend, &query)
        } else {
            sql(query)
        };
        pipeline.transforms.push((name.clone(), fields));
        nodes.push((name, rows));
        read.push(false);
    }
    let first_transform = SOURCES.len();
    for (node, (name, rows)) in nodes.into_iter().enumerate().skip(first_transform) {
        let fields = &mut pipeline.transforms[node - first_transform].1;
        // A transform can't read a parallel one.
        if !read[node] && fields.starts_with("type: sql") {
            *fields += &format!(", parallelism: {}", 1 + random.below(3));
        }
        if !read[node] || random.below(2) == 0 {
            pipeline = pipeline.sink(&name, rows);
        }
    }
    pipeline
}

#[test]
fn random_pipelines_yield_the_rows_of_their_sql() {
    let pipelines: Vec<Pipeline> = (0..24).map(random_pipeline).collect();
    check("random_pipelines_yield_the_rows_of_their_sql", &pipelines);
}

/// The only reader of `src` selects fewer columns than the dynamic table's
/// filter reads.
#[test]
fn a_dynamic_table_reads_columns_that_its_reader_leaves_out() {
    let dynamic = |sql: &str| {
        format!(
            "type: dynamic_table, backend_type: InMemory, backend_entity_name: dt, sql: \"{sql}\""
        )
    };
    let reader =
        "SELECT id, 0 AS num, _gs_op FROM src WHERE dynamic_table_check('dt', CAST(id AS VARCHAR))";
    let rows = src("").into_iter().filter(|row| row.1 == 1);
    let rows: Vec<Row> = rows.map(|row| (row.0, 0, row.2)).collect();
    let pipeline = Pipeline::new([
        (
            "dt",
            dynamic("SELECT CAST(id AS VARCHAR) AS id FROM src WHERE num = 1"),
        ),
        ("u", sql(reader)),
    ])
    .sink("u", rows);
    check(
        "a_dynamic_table_reads_columns_that_its_reader_leaves_out",
        &[pipeline],
    );
}

/// The optimizer prunes the scan of the table itself, so the reader is the only
/// one of `src`.
#[test]
fn a_table_without_rows_leaves_its_source_to_another_reader() {
    let mut pipelines = vec![];
    for backend in ["in_memory", "memory"] {
        for filter in ["1 = 0", "num = 1 AND false", "num = NULL"] {
            let pipeline = || {
                let rows = src("").into_iter().map(|row| (row.0, 0, row.2)).collect();
                Pipeline::new([
                    (
                        "t",
                        table(backend, &format!("SELECT * FROM src WHERE {filter}")),
                    ),
                    ("u", sql("SELECT id, 0 AS num, _gs_op FROM src")),
                ])
                .sink("u", rows)
            };
            pipelines.push(pipeline().sink("t", vec![]));
            pipelines.push(pipeline());
        }
    }
    check(
        "a_table_without_rows_leaves_its_source_to_another_reader",
        &pipelines,
    );
}
