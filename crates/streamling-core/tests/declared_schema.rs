//! A transform declares the columns that it produces.
//!
//! A pipeline registers each SQL transform as a view over its *unanalyzed* plan, whose schema the
//! extension nodes around it capture. There a `CASE` over `decimal_arb` is a bare `LargeBinary`,
//! `nvl(v, 0)` a `Utf8` and `CASE .. THEN 0 ELSE v END` an `Int64`, and what is planned against
//! it, transforms and sinks, would misread the column.
//!
//! These tests chain transforms the way the pipeline builder does.
use apache_avro::{from_avro_datum, to_avro_datum};
use arrow::{
    array::*,
    buffer::OffsetBuffer,
    compute::concat_batches,
    datatypes::{DataType, Field, Int32Type, Schema, TimeUnit},
    record_batch::RecordBatch,
    util::display::array_value_to_string,
};
use datafusion::{
    datasource::{MemTable, ViewTable, provider_as_source},
    logical_expr::{Extension, LogicalPlan, LogicalPlanBuilder, dml::InsertOp},
    prelude::SessionContext,
};
use std::{sync::Arc, time::Instant};
use streamling_common::{
    formats::avro::{serialize, to_avro},
    types::decimal_arb::{DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue, NativeIntKind},
};
use streamling_core::{
    dynamic_table::DynamicTableRegistry,
    operators::{
        checkpointable::CheckpointableNode,
        wrapping::{WrappingNode, WrappingSourceTableProvider},
    },
    session::SessionManager,
};

/// Rows: id 1..=4 with a = 1500000, 2000000, 3, NULL (decimal_arb(78, 0), `u256` hinted).
fn source() -> MemTable {
    let mut builder = DecimalArbArrayBuilder::with_capacity(4, "a", 78, 0).unwrap();
    builder.append_str("1500000").unwrap();
    builder.append_str("2000000").unwrap();
    builder.append_str("3").unwrap();
    builder.append_null();
    let a_field = DecimalArbType::with_native_int_kind(
        DecimalArbType::field("a", 78, 0, true).unwrap(),
        NativeIntKind::U256,
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        a_field,
        Field::new("_gs_op", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(builder.finish().into_inner().0),
            Arc::new(StringArray::from(vec!["i", "i", "i", "i"])),
        ],
    )
    .unwrap();
    MemTable::try_new(schema, vec![vec![batch]]).unwrap()
}

struct Pipeline {
    sm: SessionManager,
    ctx: SessionContext,
}

impl Pipeline {
    fn new() -> Self {
        Self::over(source())
    }

    fn over(source: MemTable) -> Self {
        let sm = SessionManager::new(100, 10, DynamicTableRegistry::new(), 1).unwrap();
        let ctx = sm.session_context();
        let provider = WrappingSourceTableProvider::new(
            Arc::new(source),
            format!("case_schema_source_{}", uuid::Uuid::new_v4()),
            None,
            None,
        );
        ctx.register_table("t", Arc::new(provider)).unwrap();
        Pipeline { sm, ctx }
    }

    /// Plan `sql` and register it as the transform `name`, as the pipeline builder does: the
    /// declared plan goes into the extension nodes and a view over them is what the next
    /// transform is planned against. Returns the declared output schema.
    async fn transform(&self, name: &str, sql: &str) -> Result<Arc<Schema>, String> {
        let (sql_plan, _source) = self
            .sm
            .create_supported_logical_plan(sql.into())
            .await
            .map_err(|e| e.to_string())?;
        let declared = sql_plan.schema().inner().clone();
        let checkpoint = LogicalPlan::Extension(Extension {
            node: Arc::new(CheckpointableNode::new(sql_plan, 10, name.into())),
        });
        let wrapped = LogicalPlan::Extension(Extension {
            node: Arc::new(WrappingNode::new_with_non_null_cols(
                checkpoint,
                format!("case_schema_{name}_{}", uuid::Uuid::new_v4()),
                vec!["id".into()],
                None,
            )),
        });
        self.ctx
            .register_table(name, Arc::new(ViewTable::new(wrapped, None)))
            .map_err(|e| e.to_string())?;
        Ok(declared)
    }

    /// The schema of the physical plan of the transform `name`.
    async fn produced(&self, name: &str) -> Result<Arc<Schema>, String> {
        let state = self.ctx.state();
        let view = self.ctx.table(name).await.map_err(|e| e.to_string())?;
        let plan = state
            .query_planner()
            .create_physical_plan(view.logical_plan(), &state)
            .await
            .map_err(|e| e.to_string())?;
        Ok(plan.schema())
    }

    /// Drain the transform `name` into a sink table and return the rows.
    async fn drain(&self, name: &str) -> Result<Vec<RecordBatch>, String> {
        let view = self
            .ctx
            .table(name)
            .await
            .map_err(|e| e.to_string())?
            .into_unoptimized_plan();
        let target =
            Arc::new(MemTable::try_new(view.schema().inner().clone(), vec![vec![]]).unwrap());
        let sink = format!("sink_{name}");
        self.ctx.register_table(&sink, target.clone()).unwrap();
        let insert = LogicalPlanBuilder::insert_into(
            view,
            &sink,
            provider_as_source(target),
            InsertOp::Append,
        )
        .unwrap()
        .build()
        .unwrap();
        let df = self.sm.new_df(insert);
        let physical = df.create_physical_plan().await.map_err(|e| e.to_string())?;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            datafusion::physical_plan::collect(physical, Arc::new(df.task_ctx())),
        )
        .await
        .expect("bounded plan must drain")
        .map_err(|e| e.to_string())?;
        self.ctx
            .table(&sink)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())
    }
}

fn texts(batches: &[RecordBatch], column: &str) -> Vec<Option<String>> {
    let mut out = vec![];
    for batch in batches {
        let array = batch.column_by_name(column).unwrap();
        let array = arrow::compute::cast(array, &DataType::Utf8).unwrap();
        let array = array.as_any().downcast_ref::<StringArray>().unwrap();
        out.extend(array.iter().map(|v| v.map(str::to_string)));
    }
    out
}

const CASE_SAME_SCALE: &str = "SELECT id, CASE WHEN id > 1 THEN a ELSE a END AS v FROM t";
/// Branches at different scales: the division result is `decimal_arb(_, 18)`, the other branch
/// scale 0. The analyzer brings both to the common scale; the declared schema must say so too.
const CASE_MIXED_SCALE: &str = "SELECT id, CASE WHEN id <= 2 THEN a / 1000 ELSE a END AS v FROM t";

#[tokio::test]
async fn case_output_is_declared_as_decimal_arb() {
    for sql in [CASE_SAME_SCALE, CASE_MIXED_SCALE] {
        let p = Pipeline::new();
        let declared = p.transform("up", sql).await.unwrap();
        let v = declared.field_with_name("v").unwrap();
        assert!(
            DecimalArbType::is_decimal_arb_field(v),
            "declared schema of a CASE over decimal_arb lost its decimal type: {v:?}\nSQL: {sql}"
        );
    }
}

#[tokio::test]
async fn case_output_declares_the_scale_the_analyzer_settles_on() {
    let p = Pipeline::new();
    let declared = p.transform("up", CASE_MIXED_SCALE).await.unwrap();
    let v = declared.field_with_name("v").unwrap();
    let (_, scale) = DecimalArbType::precision_scale_from_field(v).expect("decimal_arb field");
    assert_eq!(
        scale, 18,
        "division yields scale 18 and the CASE merges to it"
    );
}

#[tokio::test]
async fn text_cast_downstream_of_a_case_prints_the_number() {
    let p = Pipeline::new();
    p.transform("up", CASE_SAME_SCALE).await.unwrap();
    p.transform("down", "SELECT id, CAST(v AS VARCHAR) AS txt FROM up")
        .await
        .unwrap();
    let rows = p.drain("down").await.unwrap();
    assert_eq!(
        texts(&rows, "txt"),
        vec![
            Some("1500000".into()),
            Some("2000000".into()),
            Some("3".into()),
            None
        ]
    );
}

#[tokio::test]
async fn text_cast_downstream_of_a_mixed_scale_case_prints_the_number() {
    let p = Pipeline::new();
    p.transform("up", CASE_MIXED_SCALE).await.unwrap();
    p.transform("down", "SELECT id, CAST(v AS TEXT) AS txt FROM up")
        .await
        .unwrap();
    let rows = p.drain("down").await.unwrap();
    assert_eq!(
        texts(&rows, "txt"),
        vec![
            Some("1500.000000000000000000".into()),
            Some("2000.000000000000000000".into()),
            Some("3.000000000000000000".into()),
            None
        ]
    );
}

#[tokio::test]
async fn arithmetic_downstream_of_a_case_plans_and_computes() {
    let p = Pipeline::new();
    p.transform("up", CASE_SAME_SCALE).await.unwrap();
    p.transform("down", "SELECT id, CAST(v + 1 AS TEXT) AS txt FROM up")
        .await
        .expect("v + 1 over a CASE column must plan");
    let rows = p.drain("down").await.unwrap();
    assert_eq!(
        texts(&rows, "txt"),
        vec![
            Some("1500001".into()),
            Some("2000001".into()),
            Some("4".into()),
            None
        ]
    );
}

/// NULLs have no scale, whichever transform they come from.
#[tokio::test]
async fn a_null_column_of_another_transform_unites_with_a_decimal() {
    let numbers = ["1500000", "2000000", "3"].map(|text| Some(text.to_string()));
    let mut wrong = vec![];
    for null in [
        "NULL",
        "CAST(NULL AS VARCHAR)",
        "arrow_cast(NULL, 'LargeBinary')",
        "CASE WHEN false THEN a END",
    ] {
        for columns in ["*", "id, v, _gs_op"] {
            let nulls = format!("SELECT {columns} FROM renamed");
            let decimals = "SELECT id, a AS v, _gs_op FROM t WHERE id < 4";
            for (union, expected) in [
                (
                    format!("{decimals} UNION ALL {nulls}"),
                    [&numbers[..], &[None, None, None, None]].concat(),
                ),
                (
                    format!("{nulls} UNION ALL {decimals}"),
                    [&[None, None, None, None], &numbers[..]].concat(),
                ),
            ] {
                let p = Pipeline::new();
                let nulls = format!("SELECT id, {null} AS n, _gs_op FROM t");
                p.transform("nulls", &nulls).await.unwrap();
                let renamed = "SELECT id, n AS v, _gs_op FROM nulls";
                p.transform("renamed", renamed).await.unwrap();
                let read = "SELECT id, CAST(v AS VARCHAR) AS txt FROM united";
                let rows = async {
                    p.transform("united", &union).await?;
                    p.transform("read", read).await?;
                    p.drain("read").await
                };
                let rows = rows.await.map(|rows| texts(&rows, "txt"));
                if rows.as_ref() != Ok(&expected) {
                    wrong.push(format!("{null}: {union}: {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn columns_that_were_already_declared_correctly_are_untouched() {
    // COALESCE and a plain column carry their metadata at plan time; the fix must not add a
    // projection (or change the schema) for them.
    let p = Pipeline::new();
    let declared = p
        .transform("up", "SELECT id, a, COALESCE(a, 0) AS c FROM t")
        .await
        .unwrap();
    for name in ["a", "c"] {
        assert!(DecimalArbType::is_decimal_arb_field(
            declared.field_with_name(name).unwrap()
        ));
    }
    let (plan, _) =
        p.sm.create_supported_logical_plan("SELECT id, a, COALESCE(a, 0) AS c FROM t".into())
            .await
            .unwrap();
    // Projection(id, a, c, _gs_op) directly over the scan: no extra relabelling layer.
    match &plan {
        LogicalPlan::Projection(projection) => assert!(
            matches!(projection.input.as_ref(), LogicalPlan::TableScan(_)),
            "unexpected extra layer:\n{}",
            plan.display_indent()
        ),
        other => panic!("unexpected plan shape: {}", other.display_indent()),
    }
}

/// Rows of every kind of column, the second one NULL but for `id`, `b` and `s`.
fn wide_source() -> MemTable {
    let arb = |name: &str, precision, scale, values: [Option<&str>; 3]| {
        let mut builder = DecimalArbArrayBuilder::with_capacity(3, name, precision, scale).unwrap();
        for value in values {
            match value {
                Some(value) => builder.append_str(value).unwrap(),
                None => builder.append_null(),
            }
        }
        let array: ArrayRef = Arc::new(builder.finish().into_inner().0);
        (
            DecimalArbType::field(name, precision, scale, true).unwrap(),
            array,
        )
    };
    let column =
        |name: &str, array: ArrayRef| (Field::new(name, array.data_type().clone(), true), array);
    let decimals = Decimal128Array::from(vec![Some(1500), None, Some(2000)])
        .with_precision_and_scale(20, 3)
        .unwrap();
    let (item, items) = arb("item", 78, 0, [Some("5"), None, Some("7")]);
    let list = ListArray::new(
        Arc::new(item),
        OffsetBuffer::from_lengths([2, 0, 1]),
        items,
        Some(vec![true, false, true].into()),
    );
    // The second struct is NULL, and so is the inner one of the third. Both hold values.
    let (inner, nested) = arb("w", 40, 3, [Some("5.125"), Some("6"), Some("8")]);
    let nested = StructArray::new(
        vec![inner].into(),
        vec![nested],
        Some(vec![true, true, false].into()),
    );
    let (field, numbers) = arb("v", 78, 0, [Some("5"), Some("6"), Some("7")]);
    let structs = StructArray::new(
        vec![
            Field::new("k", DataType::Int64, false),
            field,
            Field::new("n", nested.data_type().clone(), true),
        ]
        .into(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            numbers,
            Arc::new(nested),
        ],
        Some(vec![true, false, true].into()),
    );
    let nanos = TimestampNanosecondArray::from(vec![Some(1_000_000_000), None, Some(0)]);
    let dictionary: DictionaryArray<Int32Type> = [Some("p"), None, Some("q")].into_iter().collect();
    let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = [
        (
            Field::new("id", DataType::Int64, false),
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
        column(
            "k",
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
        ),
        column("b", Arc::new(BooleanArray::from(vec![true, false, false]))),
        column("s", Arc::new(StringArray::from(vec!["x", "y", "z"]))),
        arb("v", 78, 0, [Some("5"), None, Some("7")]),
        arb("w", 40, 3, [Some("5.125"), None, Some("7.5")]),
        column("l", Arc::new(list)),
        column("st", Arc::new(structs)),
        column("d", Arc::new(decimals)),
        column(
            "f",
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(2.0)])),
        ),
        column(
            "sv",
            Arc::new(StringViewArray::from(vec![Some("a"), None, Some("1")])),
        ),
        column(
            "bv",
            Arc::new(BinaryViewArray::from(vec![
                Some(b"a".as_ref()),
                None,
                Some(b"1"),
            ])),
        ),
        column(
            "lb",
            Arc::new(LargeBinaryArray::from(vec![
                Some(b"a".as_ref()),
                None,
                Some(b"1"),
            ])),
        ),
        column("dict", Arc::new(dictionary)),
        column("ts", Arc::new(nanos.with_timezone("UTC"))),
        column(
            "tn",
            Arc::new(TimestampMillisecondArray::from(vec![
                Some(1000),
                None,
                Some(0),
            ])),
        ),
        (
            Field::new("_gs_op", DataType::Utf8, false),
            Arc::new(StringArray::from(vec!["i"; 3])),
        ),
    ]
    .into_iter()
    .unzip();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    MemTable::try_new(schema, vec![vec![batch]]).unwrap()
}

fn type_name(field: &Field) -> String {
    if let Some((precision, scale)) = DecimalArbType::precision_scale_from_field(field) {
        return format!("arb({precision}, {scale})");
    }
    let fields = |fields: &arrow::datatypes::Fields| {
        let fields: Vec<String> = fields
            .iter()
            .map(|field| format!("{} {}", field.name(), type_name(field)))
            .collect();
        fields.join(", ")
    };
    match field.data_type() {
        DataType::List(item) => format!("List({})", type_name(item)),
        DataType::Struct(children) => format!("Struct({})", fields(children)),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(entry) => {
                format!("Map({}, {})", type_name(&entry[0]), type_name(&entry[1]))
            }
            other => other.to_string(),
        },
        DataType::Timestamp(TimeUnit::Millisecond, zone) => format!("Timestamp(ms, {zone:?})"),
        other => other.to_string(),
    }
}

fn value(field: &Field, array: &ArrayRef, row: usize) -> String {
    if array.is_null(row) {
        return "NULL".into();
    }
    if let Some((_, scale)) = DecimalArbType::precision_scale_from_field(field) {
        let bytes = array.as_binary::<i64>().value(row);
        return DecimalArbValue::from_canonical_bytes_at_scale(bytes, scale)
            .unwrap()
            .to_string();
    }
    match field.data_type() {
        DataType::List(item) => {
            let items = array.as_list::<i32>().value(row);
            let items: Vec<String> = (0..items.len()).map(|i| value(item, &items, i)).collect();
            format!("[{}]", items.join(", "))
        }
        DataType::Struct(fields) => {
            let columns = array.as_struct().columns();
            let values: Vec<String> = fields
                .iter()
                .zip(columns)
                .map(|(field, column)| value(field, column, row))
                .collect();
            format!("{{{}}}", values.join(", "))
        }
        DataType::Map(..) => {
            let entries = array.as_map().value(row);
            let (fields, columns) = (entries.fields(), entries.columns());
            let part = |i: usize, entry| value(&fields[i], &columns[i], entry);
            let entries: Vec<String> = (0..entries.len())
                .map(|entry| format!("{}: {}", part(0, entry), part(1, entry)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        }
        _ => array_value_to_string(array, row).unwrap(),
    }
}

/// `expression => type => rows` of a column over [`wide_source`], or of the column `x` of a query.
const COLUMNS: &str = r#"
nvl(v, 0) => arb(78, 0) => 5 0 7
nvl(0, v) => arb(78, 0) => 0 0 0
nvl(v, 1.5) => arb(79, 1) => 5.0 1.5 7.0
coalesce(nvl(v, 0), nullif(v, f)) => arb(78, 0) => 5 0 7
ifnull(v, 0) => arb(78, 0) => 5 0 7
ifnull(w, v) => arb(81, 3) => 5.125 NULL 7.500
nvl(w, d) => arb(40, 3) => 5.125 NULL 7.500
nvl2(v, v, 0) => arb(78, 0) => 5 0 7
nvl2(k, v, NULL) => arb(78, 0) => 5 NULL 7
nvl2(nullif(k, 3), v, w) => arb(81, 3) => 5.000 NULL 7.500
coalesce(v, 0) => arb(78, 0) => 5 0 7
coalesce(0, v) => arb(78, 0) => 0 0 0
coalesce(v, w) => arb(81, 3) => 5.000 NULL 7.000
coalesce(coalesce(v, w), 0) => arb(81, 3) => 5.000 0 7.000
coalesce(coalesce(v, NULL), 0) => arb(78, 0) => 5 0 7
coalesce(NULL, w) => arb(40, 3) => 5.125 NULL 7.500
nvl(v, NULL) => arb(78, 0) => 5 NULL 7
nvl(NULL, w) => arb(40, 3) => 5.125 NULL 7.500
nullif(v, 5) => arb(78, 0) => NULL NULL 7
nullif(5, v) => arb(78, 0) => NULL 5 5
greatest(v, 6) => arb(78, 0) => 6 6 7
greatest(6, v) => arb(78, 0) => 6 6 7
least(v, w) => arb(81, 3) => 5.000 NULL 7.000
CASE WHEN v IS NULL THEN 0 ELSE v END => arb(78, 0) => 5 0 7
CASE WHEN v IS NOT NULL THEN v ELSE 0 END => arb(78, 0) => 5 0 7
CASE WHEN b THEN 1.5 ELSE v END => arb(79, 1) => 1.5 NULL 7.0
CASE WHEN b THEN v ELSE 1.5 END => arb(79, 1) => 5.0 1.5 1.5
CASE WHEN b THEN d ELSE v END => arb(81, 3) => 1.500 NULL 7.000
CASE WHEN b THEN NULL ELSE v END => arb(78, 0) => NULL NULL 7
CASE WHEN b THEN '0' ELSE v END => arb(78, 0) => 0 NULL 7
CASE WHEN b THEN 0 ELSE v / 3 END => arb(96, 18) => 0 NULL 2.333333333333333333
CASE s WHEN 'x' THEN 0 ELSE v END => arb(78, 0) => 0 NULL 7
CASE s WHEN 'x' THEN v ELSE 0 END => arb(78, 0) => 5 0 0
CASE v WHEN 5 THEN 0 ELSE v END => arb(78, 0) => 0 NULL 7
CASE WHEN b THEN nvl(v, 0) ELSE w END => arb(81, 3) => 5.000 NULL 7.500
nvl(CASE WHEN b THEN 0 ELSE v END, w) => arb(81, 3) => 0 NULL 7.000
v + 1 => arb(79, 0) => 6 NULL 8
1 + v => arb(79, 0) => 6 NULL 8
v * w => arb(119, 3) => 25.625 NULL 52.500
v / 3 => arb(96, 18) => 1.666666666666666667 NULL 2.333333333333333333
v % 2 => arb(20, 0) => 1 NULL 1
-v => arb(78, 0) => -5 NULL -7
abs(v) => arb(78, 0) => 5 NULL 7
v + d => arb(82, 3) => 6.500 NULL 9.000
v > 5 => Boolean => false NULL true
v = w => Boolean => false NULL false
5 < v => Boolean => false NULL true
v BETWEEN 1 AND 6 => Boolean => true NULL false
v IN (5, 6) => Boolean => true NULL false
v IS NULL => Boolean => false true false
CAST(v AS BIGINT) => Int64 => 5 NULL 7
CAST(v AS DOUBLE) => Float64 => 5.0 NULL 7.0
CAST(v AS VARCHAR) => Utf8 => 5 NULL 7
CAST(v AS DECIMAL(38, 0)) => Decimal128(38, 0) => 5 NULL 7
CAST(v AS DECIMAL(90, 2)) => arb(90, 2) => 5.00 NULL 7.00
CAST(k AS DECIMAL(78, 0)) => arb(78, 0) => 1 NULL 3
TRY_CAST(s AS DECIMAL(78, 0)) => arb(78, 0) => NULL NULL NULL
CAST(d AS DECIMAL(78, 3)) => arb(78, 3) => 1.500 NULL 2.000
CAST(NULL AS DECIMAL(78, 0)) => arb(78, 0) => NULL NULL NULL
CAST(1 AS DECIMAL(78, 0)) => arb(78, 0) => 1 1 1
CAST(w AS INT) => Int32 => 5 NULL 7
CAST(sv AS VARCHAR) => Utf8View => a NULL 1
CAST(k AS VARCHAR) => Utf8View => 1 NULL 3
arrow_cast(s, 'LargeUtf8') => LargeUtf8 => x y z
arrow_cast(k, 'Int32') => Int32 => 1 NULL 3
unnest(make_array(v)) => arb(78, 0) => 5 NULL 7
unnest(make_array(v, 0)) => arb(78, 0) => 5 0 NULL 0 7 0
unnest(make_array(0, v)) => arb(78, 0) => 0 5 0 NULL 0 7
unnest(make_array(v, w)) => arb(81, 3) => 5.000 5.125 NULL NULL 7.000 7.500
unnest(l) => arb(78, 0) => 5 NULL 7
unnest(l) + 1 => arb(79, 0) => 6 NULL 8
unnest(make_array(k)) => Int64 => 1 NULL 3
unnest(make_array(make_array(v))) => List(arb(78, 0)) => [5] [NULL] [7]
unnest(make_array(named_struct('a', v))) => Struct(a arb(78, 0)) => {5} {NULL} {7}
make_array(v) => List(arb(78, 0)) => [5] [NULL] [7]
make_array(0, v) => List(arb(78, 0)) => [0, 5] [0, NULL] [0, 7]
make_array(v, w) => List(arb(81, 3)) => [5.000, 5.125] [NULL, NULL] [7.000, 7.500]
make_array(nvl(v, 0)) => List(arb(78, 0)) => [5] [0] [7]
make_array(CASE WHEN b THEN 0 ELSE v END) => List(arb(78, 0)) => [0] [NULL] [7]
make_array(make_array(v)) => List(List(arb(78, 0))) => [[5]] [[NULL]] [[7]]
make_array(v)[1] => arb(78, 0) => 5 NULL 7
make_array(nvl(v, 0))[1] => arb(78, 0) => 5 0 7
make_array(k, NULL) => List(Int64) => [1, NULL] [NULL, NULL] [3, NULL]
make_array(s, sv) => List(Utf8View) => [x, a] [y, NULL] [z, 1]
array_distinct(make_array(v, v)) => List(arb(78, 0)) => [5] [NULL] [7]
named_struct('a', v) => Struct(a arb(78, 0)) => {5} {NULL} {7}
named_struct('a', nvl(v, 0), 'b', k) => Struct(a arb(78, 0), b Int64) => {5, 1} {0, NULL} {7, 3}
named_struct('a', make_array(v)) => Struct(a List(arb(78, 0))) => {[5]} {[NULL]} {[7]}
named_struct('a', v)['a'] => arb(78, 0) => 5 NULL 7
struct(v, nvl(k, 0)) => Struct(c0 arb(78, 0), c1 Int64) => {5, 1} {NULL, 0} {7, 3}
nvl(k, 0) => Int64 => 1 0 3
nvl(k, 1.5) => Float64 => 1.0 1.5 3.0
CASE WHEN b THEN 0 ELSE f END => Float64 => 0.0 NULL 2.0
CASE WHEN b THEN k ELSE f END => Float64 => 1.0 NULL 2.0
nvl(d, 0) => Float64 => 1.5 0.0 2.0
coalesce(d, k) => Decimal128(23, 3) => 1.500 NULL 2.000
greatest(k, f) => Float64 => 1.5 NULL 3.0
s => Utf8 => x y z
sv => Utf8View => a NULL 1
s || sv => Utf8View => xa NULL z1
nvl(sv, s) => Utf8View => a y 1
nvl(s, sv) => Utf8View => x y z
coalesce(s, sv) => Utf8View => x y z
concat(s, k) => Utf8 => x1 y z3
upper(sv) => Utf8View => A NULL 1
regexp_replace(sv, 'a', 'b') => Utf8 => b NULL 1
CASE WHEN b THEN s ELSE sv END => Utf8View => x NULL 1
CASE WHEN b THEN sv ELSE s END => Utf8View => a y z
string_to_array(s, ',') => List(Utf8) => [x] [y] [z]
md5(s) => Utf8View => 9dd4e461268c8034f5c8564e155c67a6 415290769594460e2e485922904f345d fbade9e36a3f36d3d676c1b808451dd7
length(sv) => Int32 => 1 NULL 1
bv => BinaryView => 61 NULL 31
lb => LargeBinary => 61 NULL 31
nvl(bv, lb) => Utf8 => a NULL 1
dict => Dictionary(Int32, Utf8) => p NULL q
upper(dict) => Utf8View => P NULL Q
nvl(dict, 'z') => Utf8View => p z q
CASE WHEN b THEN dict ELSE s END => Dictionary(Int32, Utf8) => p y z
dict = 'p' => Boolean => true NULL false
ts => Timestamp(ns, "UTC") => 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z
tn => Timestamp(ms, None) => 1970-01-01T00:00:01 NULL 1970-01-01T00:00:00
nvl(ts, tn) => Utf8 => 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z
CASE WHEN b THEN tn ELSE ts END => Timestamp(ms, Some("UTC")) => 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z
CAST(ts AS TIMESTAMP) => Timestamp(ns) => 1970-01-01T00:00:01 NULL 1970-01-01T00:00:00
date_trunc('second', ts) => Timestamp(ns, "UTC") => 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z
to_timestamp(k) => Timestamp(ns) => 1970-01-01T00:00:01 NULL 1970-01-01T00:00:03
ts > tn => Boolean => false NULL false
ts + INTERVAL '1 second' => Timestamp(ns, "UTC") => 1970-01-01T00:00:02Z NULL 1970-01-01T00:00:01Z
CAST(ts AS DATE) => Date32 => 1970-01-01 NULL 1970-01-01
to_timestamp_millis(k) => Timestamp(ms, None) => 1970-01-01T00:00:00.001 NULL 1970-01-01T00:00:00.003
1 => Int64 => 1 1 1
'a' => Utf8 => a a a
b AND k > 1 => Boolean => false false false
SELECT id, CAST(NULL AS VARCHAR) AS x FROM t UNION ALL SELECT id, v AS x FROM t => arb(78, 0) => NULL NULL NULL 5 NULL 7
SELECT id, NULL AS x FROM t UNION ALL SELECT id, v AS x FROM t => arb(78, 0) => NULL NULL NULL 5 NULL 7
SELECT id, v AS x FROM t UNION ALL SELECT id, CAST(NULL AS VARCHAR) AS x FROM t => arb(78, 0) => 5 NULL 7 NULL NULL NULL
SELECT id, v AS x FROM t UNION ALL SELECT id, NULL AS x FROM t => arb(78, 0) => 5 NULL 7 NULL NULL NULL
SELECT id, v AS x FROM t UNION ALL SELECT id, NULL AS x FROM t UNION ALL SELECT id, w AS x FROM t => arb(81, 3) => 5.000 NULL 7.000 NULL NULL NULL 5.125 NULL 7.500
SELECT id, v AS x FROM t UNION ALL SELECT id, w AS x FROM t => arb(81, 3) => 5.000 NULL 7.000 5.125 NULL 7.500
SELECT id, w AS x FROM t UNION ALL SELECT id, v AS x FROM t => arb(81, 3) => 5.125 NULL 7.500 5.000 NULL 7.000
SELECT id, nvl(v, 0) AS x FROM t UNION ALL SELECT id, w AS x FROM t => arb(81, 3) => 5.000 0 7.000 5.125 NULL 7.500
SELECT id, w AS x FROM t UNION ALL SELECT id, nvl(v, 0) AS x FROM t => arb(81, 3) => 5.125 NULL 7.500 5.000 0 7.000
SELECT id, v AS x FROM t UNION ALL SELECT id, CASE WHEN b THEN 0 ELSE v END AS x FROM t => arb(78, 0) => 5 NULL 7 0 NULL 7
SELECT id, CAST(v AS BIGINT) AS x FROM t UNION ALL SELECT id, k AS x FROM t => Int64 => 5 NULL 7 1 NULL 3
SELECT id, s AS x FROM t UNION ALL SELECT id, sv AS x FROM t => Utf8View => x y z a NULL 1
SELECT id, sv AS x FROM t UNION ALL SELECT id, s AS x FROM t => Utf8View => a NULL 1 x y z
SELECT id, s AS x FROM t UNION ALL SELECT id, dict AS x FROM t => Dictionary(Int32, Utf8) => x y z p NULL q
SELECT id, dict AS x FROM t UNION ALL SELECT id, s AS x FROM t => Dictionary(Int32, Utf8) => p NULL q x y z
SELECT id, k AS x FROM t UNION ALL SELECT id, f AS x FROM t => Float64 => 1.0 NULL 3.0 1.5 NULL 2.0
SELECT id, ts AS x FROM t UNION ALL SELECT id, tn AS x FROM t => Timestamp(ms, Some("UTC")) => 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z
SELECT id, tn AS x FROM t UNION ALL SELECT id, ts AS x FROM t => Timestamp(ms, Some("UTC")) => 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z 1970-01-01T00:00:01Z NULL 1970-01-01T00:00:00Z
SELECT id, bv AS x FROM t UNION ALL SELECT id, lb AS x FROM t => BinaryView => 61 NULL 31 61 NULL 31
CASE WHEN b THEN make_array(v) ELSE make_array(nvl(v, 0)) END => List(arb(78, 0)) => [5] [0] [7]
CASE WHEN b THEN named_struct('v', CAST(v AS DECIMAL(80, 3))) ELSE named_struct('v', CAST(w AS DECIMAL(80, 3))) END => Struct(v arb(80, 3)) => {5.000} {NULL} {7.500}
CASE WHEN b THEN make_array(v) ELSE make_array(NULL) END => List(arb(78, 0)) => [5] [NULL] [NULL]
coalesce(CASE WHEN b THEN make_array(named_struct('v', v)) END, make_array(named_struct('v', nvl(v, 0)))) => List(Struct(v arb(78, 0))) => [{5}] [{0}] [{7}]
make_array(named_struct('v', v), named_struct('v', nvl(v, 0))) => List(Struct(v arb(78, 0))) => [{5}, {5}] [{NULL}, {0}] [{7}, {7}]
array_append(make_array(make_array(v)), make_array(NULL)) => List(List(arb(78, 0))) => [[5], [NULL]] [[NULL], [NULL]] [[7], [NULL]]
array_concat(make_array(named_struct('v', v)), make_array(named_struct('v', nvl(v, 0)))) => List(Struct(v arb(78, 0))) => [{5}, {5}] [{NULL}, {0}] [{7}, {7}]
array_concat(make_array(make_array(v)), make_array(make_array(nvl(v, 0)))) => List(List(arb(78, 0))) => [[5], [5]] [[NULL], [0]] [[7], [7]]
array_concat(l, make_array(nvl(v, 0))) => List(arb(78, 0)) => [5, NULL, 5] [0] [7, 7]
array_union(l, make_array(nvl(v, 0))) => List(arb(78, 0)) => [5, NULL] NULL [7]
array_intersect(l, make_array(nvl(v, 0))) => List(arb(78, 0)) => [5] NULL [7]
array_except(l, make_array(nvl(v, 0))) => List(arb(78, 0)) => [NULL] NULL []
SELECT id, named_struct('v', v) AS x FROM t UNION ALL SELECT id, named_struct('v', v) AS x FROM t => Struct(v arb(78, 0)) => {5} {NULL} {7} {5} {NULL} {7}
SELECT id, named_struct('v', nvl(v, 0)) AS x FROM t UNION ALL SELECT id, named_struct('v', v) AS x FROM t => Struct(v arb(78, 0)) => {5} {0} {7} {5} {NULL} {7}
SELECT id, named_struct('v', v, 'w', w) AS x FROM t UNION ALL SELECT id, named_struct('w', w, 'v', v) AS x FROM t => Struct(v arb(78, 0), w arb(40, 3)) => {5, 5.125} {NULL, NULL} {7, 7.500} {5, 5.125} {NULL, NULL} {7, 7.500}
SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, make_array(v, 0) AS x FROM t => List(arb(78, 0)) => [5] [NULL] [7] [5, 0] [NULL, 0] [7, 0]
SELECT id, make_array(named_struct('v', v)) AS x FROM t UNION ALL SELECT id, make_array(named_struct('v', nvl(v, 0))) AS x FROM t => List(Struct(v arb(78, 0))) => [{5}] [{NULL}] [{7}] [{5}] [{0}] [{7}]
SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, NULL AS x FROM t => List(arb(78, 0)) => [5] [NULL] [7] NULL NULL NULL
SELECT id, make_array(NULL) AS x FROM t UNION ALL SELECT id, make_array(v) AS x FROM t => List(arb(78, 0)) => [NULL] [NULL] [NULL] [5] [NULL] [7]
SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, make_array(CAST(3 AS DECIMAL(78, 0))) AS x FROM t => List(arb(78, 0)) => [5] [NULL] [7] [3] [3] [3]
SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, make_array(nvl(v, 0)) AS x FROM t => List(arb(78, 0)) => [5] [NULL] [7] [5] [NULL] [7] [5] [0] [7]
SELECT id, x['v'] AS x FROM (SELECT id, named_struct('v', v) AS x FROM t UNION ALL SELECT id, named_struct('v', nvl(v, 0)) AS x FROM t) q => arb(78, 0) => 5 NULL 7 5 0 7
WITH c AS (SELECT id, named_struct('v', v) AS y FROM t) SELECT id, y AS x FROM c UNION ALL SELECT id, y AS x FROM c => Struct(v arb(78, 0)) => {5} {NULL} {7} {5} {NULL} {7}
WITH c AS (SELECT id, CASE WHEN b THEN 0 ELSE v END AS x FROM t) SELECT id, x FROM c => arb(78, 0) => 0 NULL 7
WITH c AS (SELECT id, v AS y FROM t) SELECT id, nvl(y, 0) AS x FROM c WHERE y IS NULL => arb(78, 0) => 0
SELECT id, x FROM (SELECT id, nvl(v, 0) AS x FROM t) q WHERE id > 1 => arb(78, 0) => 0 7
SELECT id, x FROM (SELECT id, unnest(make_array(v, 0)) AS x FROM t) q => arb(78, 0) => 5 0 NULL 0 7 0
SELECT id, v AS x FROM t WHERE nvl(v, 0) > 1 => arb(78, 0) => 5 7
SELECT *, nvl(v, 0) AS x FROM t => arb(78, 0) => 5 0 7
flatten(l) => List(arb(78, 0)) => [5, NULL] NULL [7]
array_compact(l) => List(arb(78, 0)) => [5] NULL [7]
array_any_value(l) => arb(78, 0) => 5 NULL 7
array_repeat(v, 2) => List(arb(78, 0)) => [5, 5] [NULL, NULL] [7, 7]
array_resize(l, 3) => List(arb(78, 0)) => [5, NULL, NULL] NULL [7, NULL, NULL]
array_resize(make_array(w), 2, v) => List(arb(40, 3)) => [5.125, 5.000] [NULL, NULL] [7.500, 7.000]
arrays_zip(make_array(k), make_array(v))[1]['2'] => arb(78, 0) => 5 NULL 7
map_entries(map(make_array(s), make_array(v))) => List(Struct(key Utf8, value arb(78, 0))) => [{x, 5}] [{y, NULL}] [{z, 7}]
CAST(make_array(v) AS VARCHAR[]) => List(Utf8View) => [5] [NULL] [7]
CAST(l AS VARCHAR) => Utf8View => [5, ] NULL [7]
TRY_CAST(make_array(w) AS VARCHAR[]) => List(Utf8View) => [5.125] [NULL] [7.500]
arrow_cast(v, 'Utf8') => Utf8 => 5 NULL 7
arrow_cast(v, 'Int64') => Int64 => 5 NULL 7
arrow_try_cast(w, 'Utf8') => Utf8 => 5.125 NULL 7.500
cast_to_type(l, make_array(s)) => List(Utf8) => [5, NULL] NULL [7]
arrow_cast(l, 'List(Utf8)') => List(Utf8) => [5, NULL] NULL [7]
array_to_string(l, ',', '-') => Utf8 => 5,- NULL 7
array_to_string(make_array(make_array(v, w)), ' ') => Utf8 => 5.000 5.125  7.000 7.500
nvl(make_array(v), make_array(nvl(v, 0))) => List(arb(78, 0)) => [5] [NULL] [7]
nvl(l, make_array(v))[1] + 1 => arb(79, 0) => 6 NULL 8
ifnull(CASE WHEN b THEN l END, make_array(nvl(v, 0))) => List(arb(78, 0)) => [5, NULL] [0] [7]
nvl(l, 'none') => Utf8 => [5, ] none [7]
nvl(v, f) => Utf8 => 5 NULL 7
nvl(f, v) => Utf8 => 1.5 NULL 2.0
SELECT id, y[1] AS x FROM (SELECT id, make_array(v) AS y FROM t) q => arb(78, 0) => 5 NULL 7
WITH q AS (SELECT id, make_array(w) AS y FROM t) SELECT id, y[1] AS x FROM q => arb(40, 3) => 5.125 NULL 7.500
SELECT id, y[1] + 1 AS x FROM (SELECT id, make_array(v) AS y FROM t) q => arb(79, 0) => 6 NULL 8
SELECT id, array_concat(y, y) AS x FROM (SELECT id, make_array(v) AS y FROM t) q => List(arb(78, 0)) => [5, 5] [NULL, NULL] [7, 7]
SELECT id, array_has(y, 5) AS x FROM (SELECT id, make_array(v) AS y FROM t) q => Boolean => true false false
SELECT id, v AS x FROM t WHERE array_has(l, nvl(v, 0)) => arb(78, 0) => 5 7
array_position(l, nvl(v, 0)) + 1 => Decimal128(21, 0) => 2 NULL 2
array_append(l, nvl(v, 0))[1] => arb(78, 0) => 5 0 7
array_length(array_remove(l, nvl(v, 0))) => UInt64 => 1 NULL 0
SELECT id, y['v'] + 1 AS x FROM (SELECT id, named_struct('v', v) AS y FROM t) q => arb(79, 0) => 6 NULL 8
SELECT id, y['v'] < 6 AS x FROM (SELECT id, named_struct('v', v) AS y FROM t) q => Boolean => true NULL false
SELECT id, y['l'][1] * y['w'] AS x FROM (SELECT id, named_struct('l', make_array(v), 'w', w) AS y FROM t) q => arb(119, 3) => 25.625 NULL 52.500
SELECT id, y + 1 AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => arb(82, 3) => 6.125 NULL 8.000
SELECT id, y * '1.5' AS x FROM (SELECT id, nvl(v, 0) AS y FROM t) q => arb(81, 1) => 7.5 0 10.5
SELECT id, -y AS x FROM (SELECT id, CASE WHEN b THEN 0 ELSE v END AS y FROM t) q => arb(78, 0) => 0 NULL -7
SELECT id, y BETWEEN 6 AND 8 AS x FROM (SELECT id, CASE WHEN b THEN v ELSE v END AS y FROM t) q => Boolean => false NULL true
SELECT id, y IN (5, 6) AS x FROM (SELECT id, CASE WHEN b THEN v ELSE v END AS y FROM t) q => Boolean => true NULL false
SELECT id, CAST(y AS VARCHAR) AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => Utf8View => 5.125 NULL 7.000
SELECT id, CAST(y AS BIGINT) AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => Int64 => 5 NULL 7
SELECT id, greatest(y, 6) AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => arb(81, 3) => 6.000 6.000 7.000
SELECT id, coalesce(y, 0) AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => arb(81, 3) => 5.125 0 7.000
SELECT id, make_array(y, 0) AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => List(arb(81, 3)) => [5.125, 0] [NULL, 0] [7.000, 0]
SELECT id, named_struct('a', y) AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q => Struct(a arb(81, 3)) => {5.125} {NULL} {7.000}
SELECT id, z['a'] + 1 AS x FROM (SELECT id, named_struct('a', y) AS z FROM (SELECT id, make_array(v)[1] AS y FROM t) q) r => arb(79, 0) => 6 NULL 8
SELECT id, y AS x FROM (SELECT id, CASE WHEN b THEN w ELSE v END AS y FROM t) q WHERE y > 6 => arb(81, 3) => 7.000
SELECT id, y + 1 AS x FROM (SELECT id, v AS y FROM t UNION ALL SELECT id, w AS y FROM t) q => arb(82, 3) => 6.000 NULL 8.000 6.125 NULL 8.500
SELECT id, make_array(y) AS x FROM (SELECT id, v AS y FROM t UNION ALL SELECT id, w AS y FROM t) q => List(arb(81, 3)) => [5.000] [NULL] [7.000] [5.125] [NULL] [7.500]
SELECT id, unnest(make_array(v, 0)) + 1 AS x FROM t => arb(79, 0) => 6 1 NULL 1 8 1
SELECT id, y + 1 AS x FROM (SELECT id, unnest(make_array(v, 0)) AS y FROM t) q => arb(79, 0) => 6 1 NULL 1 8 1
CASE WHEN b THEN w ELSE v END + 1 => arb(82, 3) => 6.125 NULL 8.000
CASE WHEN b THEN 0 ELSE v END < CASE WHEN b THEN v ELSE 9000 END => Boolean => true NULL true
CASE WHEN b THEN 0 ELSE v END < v => Boolean => true NULL false
CASE WHEN b THEN 0 ELSE v END = l[1] => Boolean => false NULL true
l[1] >= CASE WHEN b THEN 1 ELSE l[1] END => Boolean => true NULL true
named_struct('v', v, 'w', w)['v'] = CASE WHEN b THEN st['k'] ELSE v END => Boolean => false NULL true
coalesce(CASE WHEN b THEN 0 ELSE v END, 1) + l[1] => arb(79, 0) => 5 NULL 14
nvl(CASE WHEN b THEN 0 ELSE v END, 1) + v => arb(79, 0) => 5 NULL 14
abs(CASE WHEN b THEN 0 ELSE v END) = l[1] => Boolean => false NULL true
-CASE WHEN b THEN 0 ELSE v END < l[1] => Boolean => true NULL true
v + CASE WHEN b THEN d ELSE w END => arb(82, 3) => 6.500 NULL 14.500
CASE WHEN b THEN 0 ELSE d END + v => arb(82, 3) => 5.000 NULL 9.000
CASE WHEN b THEN d ELSE CAST(d AS DECIMAL(60, 5)) END < l[1] => Boolean => true NULL true
SELECT id, v AS x FROM t WHERE CASE WHEN b THEN 0 ELSE v END < CASE WHEN b THEN v ELSE 9000 END => arb(78, 0) => 5 7
nvl(v, 0) + 1 => arb(79, 0) => 6 1 8
abs(nvl(v, 0)) => arb(78, 0) => 5 0 7
named_struct('v', v)['v'] + 1 => arb(79, 0) => 6 NULL 8
st['v'] => arb(78, 0) => 5 NULL 7
st['n']['w'] + 1 => arb(41, 3) => 6.125 NULL NULL
coalesce(st['v'], 0) => arb(78, 0) => 5 0 7
map(make_array(s), make_array(v)) => Map(Utf8, arb(78, 0)) => {x: 5} {y: NULL} {z: 7}
MAP {s: v}['x'] => arb(78, 0) => 5 NULL NULL
map_values(map(make_array(s), make_array(v))) => List(arb(78, 0)) => [5] [NULL] [7]
map_extract(map(make_array(s), make_array(v)), 'x') => List(arb(78, 0)) => [5] [NULL] [NULL]
SELECT id, y['x'] + 1 AS x FROM (SELECT id, map(make_array(s), make_array(v)) AS y FROM t) q => arb(79, 0) => 6 NULL NULL
"#;

fn query(expression: &str) -> String {
    if expression.starts_with("SELECT") || expression.starts_with("WITH") {
        return expression.into();
    }
    format!("SELECT id, {expression} AS x FROM t")
}

/// The type and the rows of the column that `transform` writes to a sink.
async fn written(p: &Pipeline, transform: &str) -> Result<(String, String), String> {
    let batches = p.drain(transform).await?;
    let schema = batches
        .first()
        .map_or_else(|| Arc::new(Schema::empty()), |b| b.schema());
    let Ok(column) = schema.index_of("x") else {
        return Err("no rows".into());
    };
    let rows: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| value(schema.field(column), batch.column(column), row))
        })
        .collect();
    Ok((type_name(schema.field(column)), rows.join(" ")))
}

async fn check_column(expression: &str) -> Result<(String, String), String> {
    let p = Pipeline::over(wide_source());
    let declared = p.transform("up", &query(expression)).await?;
    let produced = p.produced("up").await?;
    for (declared, produced) in declared.fields().iter().zip(produced.fields()) {
        if type_name(declared) != type_name(produced)
            || DecimalArbType::native_int_kind_from_field(declared)
                != DecimalArbType::native_int_kind_from_field(produced)
        {
            return Err(format!("declares {declared:?}, but produces {produced:?}"));
        }
    }
    let direct = written(&p, "up").await?;
    p.transform("down", "SELECT id, x FROM up").await?;
    let read = written(&p, "down").await?;
    if read != direct {
        return Err(format!("{direct:?}, but a transform reads {read:?}"));
    }
    if direct.0.starts_with("arb") {
        p.transform("text", "SELECT id, CAST(x AS VARCHAR) AS x FROM up")
            .await?;
        let (_, text) = written(&p, "text").await?;
        if text != direct.1 {
            return Err(format!("{direct:?}, but its text is {text}"));
        }
    }
    Ok(direct)
}

#[tokio::test]
async fn a_transform_declares_what_it_produces() {
    let mut wrong = vec![];
    for line in COLUMNS.trim().lines() {
        let [expression, data_type, rows] = line.split(" => ").collect::<Vec<_>>()[..] else {
            panic!("not a case: {line}");
        };
        match check_column(expression).await {
            Ok((t, r)) if t == data_type && r == rows => {}
            other => wrong.push(format!("{expression}: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_long_sum_plans_as_fast_as_a_short_one() {
    for term in ["nvl(v, 0)", "CASE WHEN b THEN v ELSE w END"] {
        // One that takes twice as long with every term fails before the long one hangs.
        for terms in [14, 30] {
            let p = Pipeline::over(wide_source());
            let sum = query(&vec![term; terms].join(" + "));
            let start = Instant::now();
            p.transform("up", &sum).await.unwrap();
            let took = start.elapsed();
            assert!(took.as_secs() < 5, "{terms} times {term}: {took:?}");
        }
    }
}

#[tokio::test]
async fn a_union_of_many_branches_is_planned() {
    let p = Pipeline::over(wide_source());
    let branches = (0..100).map(|k| format!("SELECT id, v AS x FROM t WHERE k = {k}"));
    let union = branches.collect::<Vec<_>>().join(" UNION ALL ");
    p.transform("up", &union).await.unwrap();
}

#[tokio::test]
async fn a_long_chain_of_ctes_is_planned() {
    let p = Pipeline::over(wide_source());
    let ctes = (1..200).map(|i| format!("c{i} AS (SELECT id, x FROM c{})", i - 1));
    let ctes = ctes.collect::<Vec<_>>().join(", ");
    let chain = format!("WITH c0 AS (SELECT id, v AS x FROM t), {ctes} SELECT id, x FROM c199");
    p.transform("up", &chain).await.unwrap();
}

/// The row of a NULL struct still has values in its fields: what the source left there, or the
/// struct that a `CASE` did not take.
#[tokio::test]
async fn a_field_of_a_null_struct_is_null() {
    let mut wrong = vec![];
    for (structs, field, expected) in [
        ("st", "y['k']", "1 NULL 3"),
        ("st", "y['v']", "5 NULL 7"),
        ("st", "y['n']['w']", "5.125 NULL NULL"),
        ("st", "get_field(y, 'n', 'w')", "5.125 NULL NULL"),
        ("st", "y['n']['w'] IS NULL", "false true true"),
        ("CASE WHEN id = 1 THEN st END", "y['v']", "5 NULL NULL"),
        ("CASE WHEN id = 1 THEN a END", "y['id']", "1 NULL NULL"),
        ("CASE WHEN id = 1 THEN m END", "y['id']", "1 NULL NULL"),
    ] {
        let p = Pipeline::over(wide_source());
        let columns = "SELECT id, st, named_struct('id', id) AS a, \
                       MAP {replace(s, s, 'id'): id} AS m FROM t";
        p.transform("columns", columns).await.unwrap();
        let structs_above = format!("SELECT id, {structs} AS z FROM columns");
        p.transform("structs", &structs_above).await.unwrap();
        for (transform, from, structs) in [("one", "columns", structs), ("two", "structs", "z")] {
            let field = field.replace('y', &format!("({structs})"));
            let sql = format!("SELECT id, {field} AS x FROM {from}");
            p.transform(transform, &sql).await.unwrap();
            match written(&p, transform).await {
                Ok((_, rows)) if rows == expected => {}
                other => wrong.push(format!("{sql}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A cast from one container to the other would read the bytes of its decimals as they are.
#[tokio::test]
async fn containers_of_different_decimals_do_not_mix() {
    let mut taken = vec![];
    for (one, other) in [
        ("make_array(v)", "make_array(w)"),
        ("named_struct('v', v)", "named_struct('v', w)"),
        (
            "make_array(named_struct('v', v))",
            "make_array(named_struct('v', nvl(w, 0)))",
        ),
    ] {
        for (one, other) in [(one, other), (other, one)] {
            for sql in [
                format!("SELECT id, {one} AS x FROM t UNION ALL SELECT id, {other} AS x FROM t"),
                format!("CASE WHEN b THEN {one} ELSE {other} END"),
            ] {
                match check_column(&sql).await {
                    Err(e) if e.contains("cast what") => {}
                    other => taken.push(format!("{sql}: {other:?}")),
                }
            }
        }
    }
    for sql in [
        "SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, make_array(s) AS x FROM t",
        "SELECT id, make_array(v) AS x FROM t UNION ALL SELECT id, make_array(lb) AS x FROM t",
        "CASE WHEN b THEN make_array(v) ELSE make_array(s) END",
        "array_append(make_array(make_array(v)), make_array(w))",
        "nvl(make_array(v), make_array(w))",
        "nvl(l, make_array(0))",
        "array_concat(l, make_array(0))",
        "array_has(make_array(5, 6), v)",
        "SELECT id, v AS x FROM t WHERE array_has(make_array(5, 6), v)",
        "array_append(make_array(5, 6), v)",
    ] {
        match check_column(sql).await {
            Err(e) if e.contains("cast what") => {}
            other => taken.push(format!("{sql}: {other:?}")),
        }
    }
    assert!(taken.is_empty(), "{}", taken.join("\n"));
}

/// A Kafka sink registers the Avro schema of the declared columns and encodes what comes, and a
/// sink merges the batches that come.
#[tokio::test]
async fn the_columns_of_a_transform_fit_its_avro_schema() {
    let more = [
        "CASE WHEN b THEN to_timestamp(k) ELSE now() END",
        "make_array(CASE WHEN b THEN tn ELSE now() END)",
        "make_array(named_struct('a', s, 'b', k))",
        "arrow_cast(k, 'Int16')",
        "make_array(arrow_cast(k, 'UInt16'))",
        "make_array(named_struct('a', dict, 'b', bv))",
        "make_array(named_struct('q', id, 'l', make_array(named_struct('z', id))))",
        "SELECT id, make_array(named_struct('q', id)) AS x, make_array(named_struct('r', s)) AS y FROM t",
        "SELECT id, named_struct('a', named_struct('z', id)) AS x, named_struct('z', k) AS x_a FROM t",
        "SELECT id, tn AS x FROM t UNION ALL SELECT id, now() AS x FROM t",
        "SELECT id, now() AS x FROM t UNION ALL SELECT id, ts AS x FROM t",
        "SELECT id, 0 AS x FROM t UNION ALL SELECT id, k AS x FROM t",
        "SELECT id, k AS x FROM t UNION ALL SELECT id, 5 AS x FROM t",
        "SELECT id, 'q' AS x FROM t UNION ALL SELECT id, CAST(k AS VARCHAR) AS x FROM t",
        "WITH c AS (SELECT 'buy' AS side, id, v AS x FROM t UNION ALL \
         SELECT 'sell' AS side, id, CAST(0 AS DECIMAL(78, 0)) AS x FROM t) SELECT id, x FROM c",
    ];
    let columns = COLUMNS
        .lines()
        .filter_map(|line| Some(line.split_once(" => ")?.0));
    let mut wrong = vec![];
    for expression in columns.chain(more) {
        let p = Pipeline::over(wide_source());
        let declared = p.transform("up", &query(expression)).await.unwrap();
        let batches = p.drain("up").await.unwrap();
        if let Err(e) = concat_batches(&batches[0].schema(), &batches) {
            wrong.push(format!("{expression}: {e}"));
        }
        let schema = to_avro("rows", declared.fields()).unwrap();
        for row in batches.iter().flat_map(|b| serialize(&schema, b).unwrap()) {
            // A value without the index of its union still validates.
            let read = to_avro_datum(&schema, row.clone())
                .and_then(|bytes| from_avro_datum(&schema, &mut bytes.as_slice(), None));
            if !matches!(&read, Ok(read) if *read == row) {
                wrong.push(format!("{expression}: wrote {row:?}, read {read:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
