use arrow_schema::{DataType, SchemaRef};
use std::collections::{BTreeMap, HashMap};
use streamling_core::data::COLUMN_NAME_OP;
use streamling_core::error::Result;
use streamling_core::streamling_user_bail;

use crate::table_providers::postgres::type_mapping::{PgTypeOptions, get_postgres_type_info};

pub const ALLOWED_UPDATE_WHERE_OPS: &[&str] = &["=", ">", ">=", "<", "<=", "!=", "<>"];

/// Validate that all `update_where` columns exist in the schema and all operators
/// are in the allowed list. Call this at pipeline startup to fail fast on bad config.
pub fn validate_update_where(
    update_where: &BTreeMap<String, String>,
    schema: &SchemaRef,
    sink_name: &str,
) -> Result<()> {
    let schema_fields: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    for (col, op) in update_where {
        if !schema_fields.contains(col) {
            streamling_user_bail!(
                "update_where validation failed for sink '{}': column '{}' not found in schema. Available columns: {:?}",
                sink_name,
                col,
                schema_fields
            );
        }
        let op = op.trim();
        if !ALLOWED_UPDATE_WHERE_OPS.contains(&op) {
            streamling_user_bail!(
                "update_where validation failed for sink '{}': invalid operator '{}' for column '{}'. Allowed operators: {:?}",
                sink_name,
                op,
                col,
                ALLOWED_UPDATE_WHERE_OPS
            );
        }
    }
    Ok(())
}

/// The `update_where` and the dedup version column of a sink.
pub type ConditionalUpsert = (Option<BTreeMap<String, String>>, Option<String>);

/// The sink's `update_where` and dedup version column once
/// `conditional_upsert_column` is applied: a column the input has becomes a
/// `>=` condition (unless `update_where` already names it) and the version
/// that deduplication keeps the highest of. A column the input lacks changes
/// nothing. The column must be an integer: deduplication compares values,
/// and the Postgres projection turns wide numbers (`decimal_arb`, legacy
/// 256-bit integers) into text.
pub fn apply_conditional_upsert_column(
    update_where: Option<&BTreeMap<String, String>>,
    conditional_upsert_column: Option<&str>,
    schema: &SchemaRef,
    sink_name: &str,
) -> Result<ConditionalUpsert> {
    let Some(field) =
        conditional_upsert_column.and_then(|column| schema.field_with_name(column).ok())
    else {
        return Ok((update_where.cloned(), None));
    };
    if !field.data_type().is_integer() {
        streamling_user_bail!(
            "conditional_upsert_column validation failed for sink '{}': column '{}' is {}, not an integer",
            sink_name,
            field.name(),
            field.data_type()
        );
    }
    let mut conditions = update_where.cloned().unwrap_or_default();
    conditions
        .entry(field.name().clone())
        .or_insert_with(|| ">=".to_string());
    Ok((Some(conditions), Some(field.name().clone())))
}

/// The SQL cast of each bound column, by column name; `None` binds a bare
/// placeholder.
pub type CastMap = HashMap<String, Option<String>>;

/// Build INSERT ... ON CONFLICT UPDATE SQL query
pub struct PostgresQueryBuilder;

impl PostgresQueryBuilder {
    /// Build a map of column names to their SQL cast expressions
    /// Based on the original schema before transformation: a field that was
    /// converted to Utf8 for insertion is cast back to its PostgreSQL type.
    pub fn build_cast_map(
        original_schema: &SchemaRef,
        column_names: &[String],
        type_options: PgTypeOptions,
    ) -> CastMap {
        original_schema
            .fields()
            .iter()
            .filter(|f| f.name() != COLUMN_NAME_OP && column_names.contains(&f.name().to_string()))
            .map(|f| {
                let cast_type = get_postgres_type_info(f, type_options).string_cast_sql;
                (f.name().to_string(), cast_type)
            })
            .collect()
    }

    /// [`Self::build_cast_map`], plus the cast of each text column to the type
    /// `table_types` gives for it (see
    /// [`streamling_core::utils::pg::table_column_types`]). Only a text column
    /// gets one: every other value is assigned as before, so the statements of
    /// a table the sink created do not change.
    pub fn build_table_cast_map(
        original_schema: &SchemaRef,
        column_names: &[String],
        type_options: PgTypeOptions,
        table_types: &HashMap<String, Option<String>>,
    ) -> CastMap {
        let mut casts = Self::build_cast_map(original_schema, column_names, type_options);
        for field in original_schema.fields() {
            let is_text = matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            );
            if let (true, Some(cast), Some(Some(table_type))) = (
                is_text,
                casts.get_mut(field.name()),
                table_types.get(field.name()),
            ) {
                *cast = Some(table_type.clone());
            }
        }
        casts
    }

    /// Fails when `table_types`, the columns the table has, lacks one of
    /// `column_names`.
    pub fn require_columns(
        column_names: &[String],
        table_types: &HashMap<String, Option<String>>,
        sink_name: &str,
        table: &str,
    ) -> Result<()> {
        let missing: Vec<&String> = column_names
            .iter()
            .filter(|column| !table_types.contains_key(*column))
            .collect();
        if !missing.is_empty() {
            streamling_user_bail!(
                "postgres sink '{}': table {} has no column {:?}",
                sink_name,
                table,
                missing
            );
        }
        Ok(())
    }
    /// Build a WHERE clause from an update_where map.
    /// Each entry (column, operator) becomes: EXCLUDED."column" op "table"."column"
    /// Multiple entries are ANDed. Invalid operators are skipped with a warning.
    fn build_update_where_clause(
        update_where: Option<&BTreeMap<String, String>>,
        target_table: &str,
    ) -> String {
        let conditions: Vec<String> = update_where
            .into_iter()
            .flatten()
            .filter_map(|(col, op)| {
                let op = op.trim();
                if ALLOWED_UPDATE_WHERE_OPS.contains(&op) {
                    Some(format!(
                        r#"EXCLUDED."{}" {} "{}"."{}""#,
                        col, op, target_table, col
                    ))
                } else {
                    tracing::warn!(
                        "Ignoring invalid update_where operator '{}' for column '{}' (allowed: {:?})",
                        op, col, ALLOWED_UPDATE_WHERE_OPS
                    );
                    None
                }
            })
            .collect();

        if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        }
    }

    /// The columns an upsert writes: `column_names`, plus
    /// `_gs_checkpoint_epoch` when checkpoint truncation stamps each row.
    pub fn upsert_columns(column_names: &[String], with_checkpoint_epoch: bool) -> Vec<String> {
        let mut columns = column_names.to_vec();
        if with_checkpoint_epoch {
            columns.push("_gs_checkpoint_epoch".to_string());
        }
        columns
    }

    /// Whether a conflict in [`Self::build_upsert_query`] leaves the existing
    /// row untouched (`DO NOTHING`): asked for, or nothing but keys to update.
    fn conflict_does_nothing(
        column_names: &[String],
        primary_key_columns: &[String],
        on_conflict: &str,
    ) -> bool {
        on_conflict == "nothing" || column_names.iter().all(|c| primary_key_columns.contains(c))
    }

    /// Whether every row [`Self::build_upsert_query`] is given is applied. A
    /// conflict under `DO NOTHING`, or under `DO UPDATE` gated by
    /// `update_where`, can leave a row unapplied without an error.
    pub fn upsert_applies_every_row(
        column_names: &[String],
        primary_key_columns: &[String],
        on_conflict: &str,
        update_where: Option<&BTreeMap<String, String>>,
    ) -> bool {
        primary_key_columns.is_empty()
            || (!Self::conflict_does_nothing(column_names, primary_key_columns, on_conflict)
                && update_where.is_none_or(BTreeMap::is_empty))
    }

    /// Build INSERT ... ON CONFLICT UPDATE query for batch insert
    ///
    /// Returns (query_string, num_placeholders_per_row)
    /// on_conflict: "update" for DO UPDATE SET, "nothing" for DO NOTHING
    /// update_where: optional map of column->operator conditions ANDed into a WHERE clause
    ///   on DO UPDATE SET (e.g. {"updated_at": ">"} becomes WHERE EXCLUDED."updated_at" > "table"."updated_at")
    pub fn build_upsert_query(
        schema: &str,
        table: &str,
        column_names: &[String],
        primary_key_columns: &[String],
        on_conflict: &str,
        update_where: Option<&BTreeMap<String, String>>,
        target_table: &str,
    ) -> (String, usize) {
        let quoted_columns: Vec<String> =
            column_names.iter().map(|c| format!(r#""{}""#, c)).collect();

        let quoted_pk_columns: Vec<String> = primary_key_columns
            .iter()
            .map(|c| format!(r#""{}""#, c))
            .collect();

        // Columns to update (all except primary keys)
        let update_columns: Vec<String> = column_names
            .iter()
            .filter(|c| !primary_key_columns.contains(c))
            .map(|c| format!(r#""{}" = EXCLUDED."{}""#, c, c))
            .collect();

        let num_placeholders_per_row = column_names.len();

        let query = if primary_key_columns.is_empty() {
            // Simple INSERT if no primary key (VALUES placeholder will be filled in)
            format!(
                r#"INSERT INTO "{}"."{}" ({}) VALUES {}"#,
                schema,
                table,
                quoted_columns.join(", "),
                "$VALUES_PLACEHOLDER"
            )
        } else {
            // INSERT ... ON CONFLICT. With no non-PK columns there is nothing to
            // update, so an `update` conflict must degrade to DO NOTHING —
            // otherwise the SET clause is empty and Postgres rejects the query
            // with "syntax error at end of input".
            if Self::conflict_does_nothing(column_names, primary_key_columns, on_conflict) {
                format!(
                    r#"INSERT INTO "{}"."{}" ({}) VALUES {}
                    ON CONFLICT ({}) DO NOTHING"#,
                    schema,
                    table,
                    quoted_columns.join(", "),
                    // VALUES placeholder will be filled in when building query
                    "$VALUES_PLACEHOLDER",
                    quoted_pk_columns.join(", ")
                )
            } else {
                let where_clause = Self::build_update_where_clause(update_where, target_table);
                format!(
                    r#"INSERT INTO "{}"."{}" ({}) VALUES {}
                    ON CONFLICT ({}) DO UPDATE SET {}{}"#,
                    schema,
                    table,
                    quoted_columns.join(", "),
                    "$VALUES_PLACEHOLDER",
                    quoted_pk_columns.join(", "),
                    update_columns.join(", "),
                    where_clause
                )
            }
        };

        (query, num_placeholders_per_row)
    }

    /// Build VALUES clause with placeholders for a batch of rows
    /// If cast_map is provided, adds SQL casts for columns that need them (e.g., ::numeric(78,0), ::jsonb)
    pub fn build_values_clause(
        num_rows: usize,
        num_placeholders_per_row: usize,
        column_names: &[String],
        cast_map: &CastMap,
    ) -> String {
        let mut values = Vec::new();
        let mut placeholder_num = 1;

        for _ in 0..num_rows {
            let row_placeholders: Vec<String> = (0..num_placeholders_per_row)
                .map(|idx| {
                    let needs_cast = column_names
                        .get(idx)
                        .and_then(|name| cast_map.get(name))
                        .as_ref()
                        .and_then(|opt| opt.as_ref());
                    let ph = if let Some(cast_type) = needs_cast {
                        format!("${}::{}", placeholder_num, cast_type)
                    } else {
                        format!("${}", placeholder_num)
                    };
                    placeholder_num += 1;
                    ph
                })
                .collect();
            values.push(format!("({})", row_placeholders.join(", ")));
        }

        values.join(", ")
    }

    /// Build complete INSERT query with VALUES clause
    /// cast_map: the SQL cast of each column that needs one
    /// on_conflict: "update" for DO UPDATE SET, "nothing" for DO NOTHING
    /// update_where: optional map of column->operator conditions for conditional update
    /// target_table: the destination table name (used in WHERE clause column references)
    /// If checkpoint_epoch is provided, adds _gs_checkpoint_epoch column
    pub fn build_complete_upsert_query(
        schema: &str,
        table: &str,
        column_names: &[String],
        primary_key_columns: &[String],
        num_rows: usize,
        cast_map: &CastMap,
        on_conflict: &str,
        update_where: Option<&BTreeMap<String, String>>,
        target_table: &str,
        checkpoint_epoch: Option<u64>,
    ) -> String {
        let column_names_with_epoch =
            Self::upsert_columns(column_names, checkpoint_epoch.is_some());

        let (query_template, num_placeholders_per_row) = Self::build_upsert_query(
            schema,
            table,
            &column_names_with_epoch,
            primary_key_columns,
            on_conflict,
            update_where,
            target_table,
        );

        let values_clause = Self::build_values_clause(
            num_rows,
            num_placeholders_per_row,
            &column_names_with_epoch,
            cast_map,
        );

        query_template.replace("$VALUES_PLACEHOLDER", &values_clause)
    }

    /// Build DELETE query for rows matching primary key values.
    ///
    /// `cast_map` is the same column → SQL-cast map the INSERT path uses
    /// (see [`Self::build_cast_map`]). Every key the binder sends as text —
    /// `UInt64`, `Decimal128`/`Decimal256`, `decimal_arb` — needs the
    /// `::numeric(p, s)` cast here too: sqlx declares a Rust `String`
    /// parameter as `text`, and Postgres has no `numeric = text` operator, so
    /// an uncast placeholder failed at prepare with `operator does not exist`
    /// and the sink retried the DELETE forever. BIGINT and other natively
    /// bound keys get a bare placeholder, as before.
    pub fn build_delete_query(
        schema: &str,
        table: &str,
        primary_key_columns: &[String],
        num_rows: usize,
        cast_map: &CastMap,
        version_column: Option<&str>,
    ) -> String {
        if primary_key_columns.is_empty() {
            // Without primary key, we can't safely delete - this shouldn't happen
            // but we'll return an empty query
            return String::new();
        }

        let quoted_pk_columns: Vec<String> = primary_key_columns
            .iter()
            .map(|c| format!(r#""{}""#, c))
            .collect();
        // The version is bound after the keys, in the order the caller binds.
        let bound_columns: Vec<&str> = primary_key_columns
            .iter()
            .map(String::as_str)
            .chain(version_column)
            .collect();

        let mut placeholder_num = 1;
        let mut values = Vec::new();

        for _ in 0..num_rows {
            let row_placeholders: Vec<String> = bound_columns
                .iter()
                .map(|column| {
                    let ph = match cast_map.get(*column).and_then(|cast| cast.as_deref()) {
                        Some(cast_type) => format!("${}::{}", placeholder_num, cast_type),
                        None => format!("${}", placeholder_num),
                    };
                    placeholder_num += 1;
                    ph
                })
                .collect();
            values.push(row_placeholders.join(", "));
        }

        // A scalar IN list plans as `= ANY(...)` with an index scan.
        if let ([column], None) = (quoted_pk_columns.as_slice(), version_column) {
            return format!(
                r#"DELETE FROM "{schema}"."{table}" WHERE {column} IN ({})"#,
                values.join(", ")
            );
        }

        // A composite key joins a VALUES list, not `(pk1, pk2) IN ((..), ..)`:
        // Postgres expands a row IN list into one nested comparison per row,
        // and a few thousand rows exceed its stack depth limit.
        let rows: Vec<String> = values.iter().map(|row| format!("({row})")).collect();
        let mut key_match: Vec<String> = quoted_pk_columns
            .iter()
            .map(|c| format!(r#""_gs_target".{c} = "_gs_keys".{c}"#))
            .collect();
        let mut alias_columns = quoted_pk_columns;
        // A delete removes only a stored version that is not newer than its own.
        if let Some(version) = version_column {
            let version = format!(r#""{version}""#);
            key_match.push(format!(r#""_gs_target".{version} <= "_gs_keys".{version}"#));
            alias_columns.push(version);
        }

        // Both sides get aliases, so a table named like the keys alias
        // cannot collide with it.
        format!(
            r#"DELETE FROM "{schema}"."{table}" AS "_gs_target" USING (VALUES {}) AS "_gs_keys" ({}) WHERE {}"#,
            rows.join(", "),
            alias_columns.join(", "),
            key_match.join(" AND ")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};

    fn table_types(types: &[(&str, Option<&str>)]) -> HashMap<String, Option<String>> {
        types
            .iter()
            .map(|(column, pg_type)| (column.to_string(), pg_type.map(String::from)))
            .collect()
    }

    fn written_schema() -> (arrow_schema::SchemaRef, Vec<String>) {
        use arrow_schema::Schema;
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("amount", DataType::UInt64, false),
            Field::new("flag", DataType::Boolean, true),
            Field::new("note", DataType::Utf8View, true),
            Field::new(COLUMN_NAME_OP, DataType::Utf8, false),
        ]));
        let columns = ["id", "amount", "flag", "note", "_gs_checkpoint_epoch"]
            .map(String::from)
            .to_vec();
        (schema, columns)
    }

    fn statements(columns: &[String], cast_map: &CastMap) -> (String, String) {
        let key = ["id".to_string()];
        (
            PostgresQueryBuilder::build_complete_upsert_query(
                "public",
                "t",
                &columns[..4],
                &key,
                1,
                cast_map,
                "update",
                None,
                "t",
                Some(7),
            ),
            PostgresQueryBuilder::build_delete_query("public", "t", &key, 2, cast_map, None),
        )
    }

    #[test]
    fn table_cast_map_casts_only_a_text_column_of_another_type() {
        let (schema, columns) = written_schema();
        let cast_map = PostgresQueryBuilder::build_table_cast_map(
            &schema,
            &columns,
            PgTypeOptions::default(),
            &table_types(&[
                ("id", Some("numeric")),
                // Not text: assigned as before, whatever the column is.
                ("amount", Some("bigint")),
                ("flag", Some("integer")),
                ("note", Some("timestamp with time zone")),
                ("_gs_checkpoint_epoch", Some("bigint")),
                ("not_written", Some("jsonb")),
            ]),
        );
        let (upsert, delete) = statements(&columns, &cast_map);
        assert!(
            upsert.contains(
                "VALUES ($1::numeric, $2::numeric(20,0), $3, $4::timestamp with time zone, $5)"
            ),
            "{upsert}"
        );
        assert_eq!(
            delete,
            r#"DELETE FROM "public"."t" WHERE "id" IN ($1::numeric, $2::numeric)"#
        );
    }

    #[test]
    fn table_cast_map_keeps_the_statements_of_a_table_the_sink_created() {
        let (schema, columns) = written_schema();
        let value_casts =
            PostgresQueryBuilder::build_cast_map(&schema, &columns, PgTypeOptions::default());
        // What the catalog gives for `TEXT`, `NUMERIC(20,0)`, `BOOLEAN`, `BIGINT`.
        let cast_map = PostgresQueryBuilder::build_table_cast_map(
            &schema,
            &columns,
            PgTypeOptions::default(),
            &table_types(&[
                ("id", None),
                ("amount", Some("numeric")),
                ("flag", Some("boolean")),
                ("note", None),
                ("_gs_checkpoint_epoch", Some("bigint")),
            ]),
        );
        assert_eq!(cast_map, value_casts);
        let (upsert, delete) = statements(&columns, &cast_map);
        assert_eq!(
            upsert,
            r#"INSERT INTO "public"."t" ("id", "amount", "flag", "note", "_gs_checkpoint_epoch") VALUES ($1, $2::numeric(20,0), $3, $4, $5)
                    ON CONFLICT ("id") DO UPDATE SET "amount" = EXCLUDED."amount", "flag" = EXCLUDED."flag", "note" = EXCLUDED."note", "_gs_checkpoint_epoch" = EXCLUDED."_gs_checkpoint_epoch""#
        );
        assert_eq!(delete, r#"DELETE FROM "public"."t" WHERE "id" IN ($1, $2)"#);

        // A LargeUtf8 key, `update_where`, and a DELETE guarded by a version.
        let schema: SchemaRef = std::sync::Arc::new(arrow_schema::Schema::new(vec![
            Field::new("id", DataType::LargeUtf8, false),
            Field::new("amount", DataType::UInt64, false),
        ]));
        let columns: Vec<String> = ["id", "amount"].map(String::from).to_vec();
        let cast_map = PostgresQueryBuilder::build_table_cast_map(
            &schema,
            &columns,
            PgTypeOptions::default(),
            &table_types(&[("id", None), ("amount", Some("numeric"))]),
        );
        assert_eq!(
            cast_map,
            PostgresQueryBuilder::build_cast_map(&schema, &columns, PgTypeOptions::default())
        );
        let key = ["id".to_string()];
        let update_where = BTreeMap::from([("amount".to_string(), ">".to_string())]);
        assert_eq!(
            PostgresQueryBuilder::build_complete_upsert_query(
                "public",
                "t",
                &columns,
                &key,
                1,
                &cast_map,
                "update",
                Some(&update_where),
                "t",
                None,
            ),
            r#"INSERT INTO "public"."t" ("id", "amount") VALUES ($1, $2::numeric(20,0))
                    ON CONFLICT ("id") DO UPDATE SET "amount" = EXCLUDED."amount" WHERE EXCLUDED."amount" > "t"."amount""#
        );
        assert_eq!(
            PostgresQueryBuilder::build_delete_query(
                "public",
                "t",
                &key,
                1,
                &cast_map,
                Some("amount")
            ),
            r#"DELETE FROM "public"."t" AS "_gs_target" USING (VALUES ($1, $2::numeric(20,0))) AS "_gs_keys" ("id", "amount") WHERE "_gs_target"."id" = "_gs_keys"."id" AND "_gs_target"."amount" <= "_gs_keys"."amount""#
        );
    }

    #[test]
    fn require_columns_names_each_column_the_table_lacks() {
        let columns: Vec<String> = ["id", "Value", "extra"].map(String::from).to_vec();
        let error = PostgresQueryBuilder::require_columns(
            &columns,
            // A column name matches by case, as the statements quote it.
            &table_types(&[("id", Some("bigint")), ("value", None)]),
            "pg_sink",
            r#""public"."t""#,
        )
        .unwrap_err();
        assert!(!error.is_retriable() && !error.is_internal());
        assert_eq!(
            error.to_string(),
            r#"postgres sink 'pg_sink': table "public"."t" has no column ["Value", "extra"]"#
        );
    }

    #[test]
    fn test_build_delete_query_casts_text_bound_keys() {
        use arrow_schema::{Field, Schema, SchemaRef};
        use std::sync::Arc;
        // A UInt64 / Decimal / decimal_arb key is bound as a Rust `String`,
        // which sqlx types as `text`; without the cast Postgres rejects the
        // statement at prepare (`operator does not exist: numeric = text`).
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("amount", DataType::Decimal128(10, 2), false),
            Field::new("note", DataType::Utf8, true),
        ]));
        let pk = vec!["id".to_string(), "amount".to_string()];
        let cast_map = PostgresQueryBuilder::build_cast_map(&schema, &pk, PgTypeOptions::default());
        let id_cast = cast_map["id"].clone().expect("UInt64 binds as text");
        let amount_cast = cast_map["amount"]
            .clone()
            .expect("Decimal128 binds as text");
        let query =
            PostgresQueryBuilder::build_delete_query("public", "t", &pk, 2, &cast_map, None);
        assert_eq!(
            query,
            format!(
                r#"DELETE FROM "public"."t" AS "_gs_target" USING (VALUES ($1::{id_cast}, $2::{amount_cast}), ($3::{id_cast}, $4::{amount_cast})) AS "_gs_keys" ("id", "amount") WHERE "_gs_target"."id" = "_gs_keys"."id" AND "_gs_target"."amount" = "_gs_keys"."amount""#
            )
        );
    }

    #[test]
    fn test_build_delete_query_natively_bound_key_has_bare_placeholder() {
        use arrow_schema::{Field, Schema, SchemaRef};
        use std::sync::Arc;
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let pk = vec!["id".to_string()];
        let cast_map = PostgresQueryBuilder::build_cast_map(&schema, &pk, PgTypeOptions::default());
        let query =
            PostgresQueryBuilder::build_delete_query("public", "t", &pk, 1, &cast_map, None);
        assert_eq!(query, r#"DELETE FROM "public"."t" WHERE "id" IN ($1)"#);
    }

    #[test]
    fn test_build_delete_query_casts_a_text_bound_version() {
        use arrow_schema::{Field, Schema, SchemaRef};
        use std::sync::Arc;
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("vid", DataType::UInt64, false),
        ]));
        let bound = vec!["id".to_string(), "vid".to_string()];
        let cast_map =
            PostgresQueryBuilder::build_cast_map(&schema, &bound, PgTypeOptions::default());
        let query = PostgresQueryBuilder::build_delete_query(
            "public",
            "t",
            &bound[..1],
            1,
            &cast_map,
            Some("vid"),
        );
        assert!(query.contains("VALUES ($1, $2::numeric(20,0))"), "{query}");
    }

    #[test]
    fn test_build_delete_query_with_version_column_keeps_newer_rows() {
        let pk = vec!["id".to_string()];
        let query = PostgresQueryBuilder::build_delete_query(
            "public",
            "t",
            &pk,
            2,
            &std::collections::HashMap::new(),
            Some("vid"),
        );
        assert_eq!(
            query,
            r#"DELETE FROM "public"."t" AS "_gs_target" USING (VALUES ($1, $2), ($3, $4)) AS "_gs_keys" ("id", "vid") WHERE "_gs_target"."id" = "_gs_keys"."id" AND "_gs_target"."vid" <= "_gs_keys"."vid""#
        );
    }

    #[test]
    fn test_build_upsert_query_with_primary_key() {
        let columns = vec!["id".to_string(), "name".to_string(), "value".to_string()];
        let pk_columns = vec!["id".to_string()];

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            None,
            "test",
        );

        assert_eq!(placeholders, 3);
        assert!(query.contains("INSERT INTO"));
        assert!(query.contains(r#""id", "name", "value""#));
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains(r#""id""#));
        assert!(query.contains(r#""name" = EXCLUDED."name""#));
        assert!(query.contains(r#""value" = EXCLUDED."value""#));
    }

    #[test]
    fn test_build_upsert_query_pk_only_columns_falls_back_to_do_nothing() {
        // When every column is part of the primary key there is nothing to
        // update, so `on_conflict: update` must not emit an empty `DO UPDATE SET`
        // (which is invalid SQL — `syntax error at end of input`). It must fall
        // back to `DO NOTHING`.
        let columns = vec!["id".to_string()];
        let pk_columns = vec!["id".to_string()];

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            None,
            "test",
        );

        assert_eq!(placeholders, 1);
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains("DO NOTHING"), "query was: {query}");
        assert!(!query.contains("DO UPDATE SET"), "query was: {query}");
    }

    #[test]
    fn test_build_upsert_query_without_primary_key() {
        let columns = vec!["name".to_string(), "value".to_string()];
        let pk_columns = vec![];

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            None,
            "test",
        );

        assert_eq!(placeholders, 2);
        assert!(query.contains("INSERT INTO"));
        assert!(!query.contains("ON CONFLICT"));
    }

    #[test]
    fn test_build_values_clause() {
        let columns = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let cast_map = std::collections::HashMap::new();
        let clause = PostgresQueryBuilder::build_values_clause(2, 3, &columns, &cast_map);
        assert_eq!(clause, "($1, $2, $3), ($4, $5, $6)");
    }

    #[test]
    fn test_build_values_clause_with_casts() {
        let columns = vec![
            "id".to_string(),
            "value".to_string(),
            "metadata".to_string(),
        ];
        let mut cast_map = std::collections::HashMap::new();
        cast_map.insert("value".to_string(), Some("numeric(78,0)".to_string()));
        cast_map.insert("metadata".to_string(), Some("jsonb".to_string()));
        let clause = PostgresQueryBuilder::build_values_clause(1, 3, &columns, &cast_map);
        assert_eq!(clause, "($1, $2::numeric(78,0), $3::jsonb)");
    }

    #[test]
    fn test_build_complete_upsert_query() {
        let columns = vec!["id".to_string(), "name".to_string()];
        let pk_columns = vec!["id".to_string()];

        let query = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            2,
            &CastMap::new(),
            "update",
            None,
            "test",
            None,
        );

        assert!(query.contains("($1, $2), ($3, $4)"));
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains("DO UPDATE SET"));
    }

    #[test]
    fn test_build_cast_map_uint64() {
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("block_slot", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let column_names = vec![
            "id".to_string(),
            "block_slot".to_string(),
            "name".to_string(),
        ];
        let cast_map =
            PostgresQueryBuilder::build_cast_map(&schema, &column_names, PgTypeOptions::default());

        // block_slot (UInt64) should get numeric(20,0) cast
        assert_eq!(
            cast_map.get("block_slot"),
            Some(&Some("numeric(20,0)".to_string()))
        );
        // id (Int64) should not need a cast
        assert_eq!(cast_map.get("id"), Some(&None));
        // name (Utf8) should not need a cast
        assert_eq!(cast_map.get("name"), Some(&None));
    }

    #[test]
    fn test_build_cast_map_decimal128() {
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Decimal128(10, 2), false),
            Field::new("price", DataType::Decimal128(20, 4), false),
        ]));

        let column_names = vec!["id".to_string(), "amount".to_string(), "price".to_string()];
        let cast_map =
            PostgresQueryBuilder::build_cast_map(&schema, &column_names, PgTypeOptions::default());

        // amount (Decimal128(10,2)) should get numeric(10,2) cast
        assert_eq!(
            cast_map.get("amount"),
            Some(&Some("numeric(10,2)".to_string()))
        );
        // price (Decimal128(20,4)) should get numeric(20,4) cast
        assert_eq!(
            cast_map.get("price"),
            Some(&Some("numeric(20,4)".to_string()))
        );
        // id (Int64) should not need a cast
        assert_eq!(cast_map.get("id"), Some(&None));
    }

    #[test]
    fn test_build_cast_map_decimal256() {
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Decimal256(30, 6), false),
        ]));

        let column_names = vec!["id".to_string(), "value".to_string()];
        let cast_map =
            PostgresQueryBuilder::build_cast_map(&schema, &column_names, PgTypeOptions::default());

        // value (Decimal256(30,6)) should get numeric(30,6) cast
        assert_eq!(
            cast_map.get("value"),
            Some(&Some("numeric(30,6)".to_string()))
        );
        // id (Int64) should not need a cast
        assert_eq!(cast_map.get("id"), Some(&None));
    }

    // The U256/I256 cast_map test was deleted with
    // the retired types. Wide-int columns now route via decimal_arb +
    // native_int_kind; the cast_map for decimal_arb is covered by
    // test_build_cast_map_decimal256 (the decimal_arb branch is identical).

    #[test]
    fn test_build_complete_upsert_query_with_numeric_casts() {
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("block_slot", DataType::UInt64, false),
            Field::new("amount", DataType::Decimal128(10, 2), false),
        ]));

        let columns = vec![
            "id".to_string(),
            "block_slot".to_string(),
            "amount".to_string(),
        ];
        let pk_columns = vec!["id".to_string()];

        let query = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            1,
            &PostgresQueryBuilder::build_cast_map(&schema, &columns, PgTypeOptions::default()),
            "update",
            None,
            "test",
            None,
        );

        // Verify that block_slot gets numeric(20,0) cast
        assert!(query.contains("$2::numeric(20,0)"));
        // Verify that amount gets numeric(10,2) cast
        assert!(query.contains("$3::numeric(10,2)"));
        // Verify that id (Int64) doesn't get a cast
        assert!(query.contains("$1,"));
        assert!(!query.contains("$1::"));
    }

    /// A Mirror table has `"camelCase"` columns; every statement must quote the
    /// name as written so Postgres does not fold it to `camelcase`.
    #[test]
    fn mixed_case_column_names_are_quoted_as_written() {
        let columns = vec!["camelCase".to_string(), "blockNumber".to_string()];
        let pk = vec!["camelCase".to_string()];
        let update_where = BTreeMap::from([("blockNumber".to_string(), ">".to_string())]);
        let (upsert, _) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "t",
            &columns,
            &pk,
            "update",
            Some(&update_where),
            "t",
        );
        assert_eq!(
            upsert,
            r#"INSERT INTO "public"."t" ("camelCase", "blockNumber") VALUES $VALUES_PLACEHOLDER
                    ON CONFLICT ("camelCase") DO UPDATE SET "blockNumber" = EXCLUDED."blockNumber" WHERE EXCLUDED."blockNumber" > "t"."blockNumber""#
        );
        let delete = PostgresQueryBuilder::build_delete_query(
            "public",
            "t",
            &pk,
            1,
            &std::collections::HashMap::new(),
            None,
        );
        assert_eq!(
            delete,
            r#"DELETE FROM "public"."t" WHERE "camelCase" IN ($1)"#
        );
    }

    #[test]
    fn native_arrays_cast_list_columns_to_postgres_arrays() {
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let list = |element: DataType| DataType::List(Arc::new(Field::new("item", element, true)));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("hashes", list(DataType::Utf8), true),
            Field::new("logs", list(DataType::Int64), true),
            Field::new(
                "events",
                list(DataType::Struct(
                    vec![Field::new("a", DataType::Int64, true)].into(),
                )),
                true,
            ),
            Field::new("amounts", list(DataType::Decimal128(38, 18)), true),
        ]));
        let columns: Vec<String> = ["id", "hashes", "logs", "events", "amounts"]
            .map(String::from)
            .to_vec();
        let pk_columns = vec!["id".to_string()];
        let update_where = BTreeMap::from([("logs".to_string(), "!=".to_string())]);
        let upsert = |native_arrays| {
            PostgresQueryBuilder::build_complete_upsert_query(
                "public",
                "t",
                &columns,
                &pk_columns,
                1,
                &PostgresQueryBuilder::build_cast_map(
                    &schema,
                    &columns,
                    PgTypeOptions {
                        compact_decimals: false,
                        native_arrays,
                    },
                ),
                "update",
                Some(&update_where),
                "t",
                None,
            )
        };

        let query = upsert(true);
        assert!(
            // A decimal element is plain `numeric[]`, as Mirror creates it, so
            // the trimmed element text is not padded back to the scale.
            query.contains("($1, $2::text[], $3::bigint[], $4::jsonb, $5::numeric[])"),
            "{query}"
        );
        assert!(
            query.contains(r#"WHERE EXCLUDED."logs" != "t"."logs""#),
            "{query}"
        );
        assert!(
            upsert(false).contains("($1, $2::jsonb, $3::jsonb, $4::jsonb, $5::jsonb)"),
            "flag off keeps JSONB"
        );
    }

    #[test]
    fn test_build_values_clause_with_uint64_and_decimal() {
        let columns = vec![
            "id".to_string(),
            "block_slot".to_string(),
            "amount".to_string(),
        ];
        let mut cast_map = std::collections::HashMap::new();
        cast_map.insert("block_slot".to_string(), Some("numeric(20,0)".to_string()));
        cast_map.insert("amount".to_string(), Some("numeric(10,2)".to_string()));

        let clause = PostgresQueryBuilder::build_values_clause(2, 3, &columns, &cast_map);
        // First row: id (no cast), block_slot (cast), amount (cast)
        // Second row: id (no cast), block_slot (cast), amount (cast)
        assert_eq!(
            clause,
            "($1, $2::numeric(20,0), $3::numeric(10,2)), ($4, $5::numeric(20,0), $6::numeric(10,2))"
        );
    }

    #[test]
    fn test_build_complete_upsert_query_with_timestamp_cast() {
        use arrow_schema::{Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "block_timestamp",
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Second, None),
                false,
            ),
        ]));

        let columns = vec!["id".to_string(), "block_timestamp".to_string()];
        let pk_columns = vec!["id".to_string()];

        let query = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            1,
            &PostgresQueryBuilder::build_cast_map(&schema, &columns, PgTypeOptions::default()),
            "update",
            None,
            "test",
            None,
        );

        // Verify that block_timestamp gets timestamp cast
        assert!(query.contains("$2::timestamp"));
        // Verify that id (Int64) doesn't get a cast
        assert!(query.contains("$1,"));
        assert!(!query.contains("$1::"));
    }

    #[test]
    fn test_build_upsert_query_with_on_conflict_nothing() {
        let columns = vec!["id".to_string(), "name".to_string(), "value".to_string()];
        let pk_columns = vec!["id".to_string()];

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "nothing",
            None,
            "test",
        );

        assert_eq!(placeholders, 3);
        assert!(query.contains("INSERT INTO"));
        assert!(query.contains(r#""id", "name", "value""#));
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains(r#""id""#));
        assert!(query.contains("DO NOTHING"));
        assert!(!query.contains("DO UPDATE"));
        assert!(!query.contains("EXCLUDED"));
    }

    #[test]
    fn test_build_complete_upsert_query_with_on_conflict_nothing() {
        let columns = vec!["id".to_string(), "name".to_string(), "value".to_string()];
        let pk_columns = vec!["id".to_string()];

        let query = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            2,
            &CastMap::new(),
            "nothing",
            None,
            "test",
            None,
        );

        assert!(query.contains("INSERT INTO"));
        assert!(query.contains(r#""public"."test""#));
        assert!(query.contains(r#""id", "name", "value""#));
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains(r#"("id")"#));
        assert!(query.contains("DO NOTHING"));
        assert!(!query.contains("DO UPDATE"));
        assert!(!query.contains("EXCLUDED"));
        // Verify VALUES clause with 2 rows
        assert!(query.contains("($1, $2, $3), ($4, $5, $6)"));
    }

    #[test]
    fn test_build_upsert_query_with_composite_primary_key_and_nothing() {
        let columns = vec![
            "id".to_string(),
            "tenant_id".to_string(),
            "name".to_string(),
            "value".to_string(),
        ];
        let pk_columns = vec!["id".to_string(), "tenant_id".to_string()];

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "nothing",
            None,
            "test",
        );

        assert_eq!(placeholders, 4);
        assert!(query.contains("INSERT INTO"));
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains(r#""id", "tenant_id""#));
        assert!(query.contains("DO NOTHING"));
        assert!(!query.contains("DO UPDATE"));
        assert!(!query.contains("EXCLUDED"));
    }

    #[test]
    fn test_build_upsert_query_with_composite_primary_key_and_update() {
        let columns = vec![
            "id".to_string(),
            "tenant_id".to_string(),
            "name".to_string(),
            "value".to_string(),
        ];
        let pk_columns = vec!["id".to_string(), "tenant_id".to_string()];

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            None,
            "test",
        );

        assert_eq!(placeholders, 4);
        assert!(query.contains("INSERT INTO"));
        assert!(query.contains("ON CONFLICT"));
        assert!(query.contains(r#""id", "tenant_id""#));
        assert!(query.contains("DO UPDATE SET"));
        assert!(query.contains(r#""name" = EXCLUDED."name""#));
        assert!(query.contains(r#""value" = EXCLUDED."value""#));
        // Verify primary key columns are not in UPDATE SET
        assert!(!query.contains(r#""id" = EXCLUDED."id""#));
        assert!(!query.contains(r#""tenant_id" = EXCLUDED."tenant_id""#));
    }

    #[test]
    fn test_build_complete_upsert_query_with_multiple_rows() {
        // Test both strategies with multiple rows to ensure VALUES clause generation works correctly
        let columns = vec!["id".to_string(), "name".to_string(), "status".to_string()];
        let pk_columns = vec!["id".to_string()];

        // Test "nothing" strategy with 3 rows
        let query_nothing = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            3,
            &CastMap::new(),
            "nothing",
            None,
            "test",
            None,
        );

        assert!(query_nothing.contains("DO NOTHING"));
        assert!(!query_nothing.contains("DO UPDATE"));
        assert!(query_nothing.contains("($1, $2, $3), ($4, $5, $6), ($7, $8, $9)"));

        // Test "update" strategy with 3 rows
        let query_update = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            3,
            &CastMap::new(),
            "update",
            None,
            "test",
            None,
        );

        assert!(query_update.contains("DO UPDATE SET"));
        assert!(query_update.contains(r#""name" = EXCLUDED."name""#));
        assert!(query_update.contains(r#""status" = EXCLUDED."status""#));
        assert!(!query_update.contains("DO NOTHING"));
        assert!(query_update.contains("($1, $2, $3), ($4, $5, $6), ($7, $8, $9)"));
    }

    #[test]
    fn test_build_complete_upsert_query_with_checkpoint_epoch() {
        let columns = vec!["id".to_string(), "name".to_string(), "value".to_string()];
        let pk_columns = vec!["id".to_string()];

        let query = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            2,
            &CastMap::new(),
            "update",
            None,
            "test",
            Some(42),
        );

        // Verify _gs_checkpoint_epoch is included in column list
        assert!(query.contains(r#""id", "name", "value", "_gs_checkpoint_epoch""#));
        // Verify ON CONFLICT is on original PK only (not including checkpoint epoch)
        assert!(query.contains(r#"ON CONFLICT ("id")"#));
        // Verify UPDATE SET includes all non-PK columns (including checkpoint epoch)
        assert!(query.contains(r#""name" = EXCLUDED."name""#));
        assert!(query.contains(r#""value" = EXCLUDED."value""#));
        assert!(query.contains(r#""_gs_checkpoint_epoch" = EXCLUDED."_gs_checkpoint_epoch""#));
        // Verify VALUES has 4 placeholders per row (3 columns + 1 epoch)
        assert!(query.contains("($1, $2, $3, $4), ($5, $6, $7, $8)"));
    }

    #[test]
    fn test_update_where_single_condition() {
        let columns = vec![
            "id".to_string(),
            "value".to_string(),
            "updated_at".to_string(),
        ];
        let pk_columns = vec!["id".to_string()];
        let update_where = BTreeMap::from([("updated_at".to_string(), ">".to_string())]);

        let (query, placeholders) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            Some(&update_where),
            "my_table",
        );

        assert_eq!(placeholders, 3);
        assert!(query.contains("DO UPDATE SET"));
        assert!(query.contains(r#"WHERE EXCLUDED."updated_at" > "my_table"."updated_at""#));
    }

    #[test]
    fn test_update_where_multiple_conditions() {
        let columns = vec![
            "id".to_string(),
            "value".to_string(),
            "updated_at".to_string(),
            "version".to_string(),
        ];
        let pk_columns = vec!["id".to_string()];
        let update_where = BTreeMap::from([
            ("updated_at".to_string(), ">=".to_string()),
            ("version".to_string(), ">".to_string()),
        ]);

        let (query, _) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            Some(&update_where),
            "events",
        );

        assert!(query.contains("DO UPDATE SET"));
        assert!(query.contains(r#"EXCLUDED."updated_at" >= "events"."updated_at""#));
        assert!(query.contains(r#"EXCLUDED."version" > "events"."version""#));
        assert!(query.contains(" AND "));
    }

    #[test]
    fn test_update_where_complete_query() {
        let columns = vec![
            "id".to_string(),
            "value".to_string(),
            "updated_at".to_string(),
        ];
        let pk_columns = vec!["id".to_string()];
        let update_where = BTreeMap::from([("updated_at".to_string(), ">".to_string())]);

        let query = PostgresQueryBuilder::build_complete_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            2,
            &CastMap::new(),
            "update",
            Some(&update_where),
            "my_table",
            None,
        );

        assert!(query.contains("DO UPDATE SET"));
        assert!(query.contains(r#""value" = EXCLUDED."value""#));
        assert!(query.contains(r#""updated_at" = EXCLUDED."updated_at""#));
        assert!(query.contains(r#"WHERE EXCLUDED."updated_at" > "my_table"."updated_at""#));
        assert!(query.contains("($1, $2, $3), ($4, $5, $6)"));
    }

    #[test]
    fn test_update_where_equals_operator() {
        let columns = vec!["id".to_string(), "value".to_string(), "status".to_string()];
        let pk_columns = vec!["id".to_string()];
        let update_where = BTreeMap::from([("status".to_string(), "=".to_string())]);

        let (query, _) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "update",
            Some(&update_where),
            "my_table",
        );

        assert!(query.contains("DO UPDATE SET"));
        assert!(query.contains(r#"WHERE EXCLUDED."status" = "my_table"."status""#));
    }

    #[test]
    fn test_update_where_ignored_for_nothing_strategy() {
        let columns = vec!["id".to_string(), "value".to_string()];
        let pk_columns = vec!["id".to_string()];
        let update_where = BTreeMap::from([("value".to_string(), ">".to_string())]);

        let (query, _) = PostgresQueryBuilder::build_upsert_query(
            "public",
            "test",
            &columns,
            &pk_columns,
            "nothing",
            Some(&update_where),
            "test",
        );

        assert!(query.contains("DO NOTHING"));
        assert!(!query.contains("WHERE"));
    }

    #[test]
    fn conditional_upsert_column_applies_only_to_an_integer_column_present() {
        use arrow_schema::Schema;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("vid", DataType::Int64, false),
            Field::new("amount", DataType::Utf8, false),
        ]));
        let user = BTreeMap::from([("vid".to_string(), ">".to_string())]);

        let (conditions, version) =
            apply_conditional_upsert_column(None, Some("vid"), &schema, "s").unwrap();
        assert_eq!(
            conditions,
            Some(BTreeMap::from([("vid".to_string(), ">=".to_string())]))
        );
        assert_eq!(version.as_deref(), Some("vid"));

        let (conditions, _) =
            apply_conditional_upsert_column(Some(&user), Some("vid"), &schema, "s").unwrap();
        assert_eq!(conditions, Some(user.clone()));

        let (conditions, version) =
            apply_conditional_upsert_column(Some(&user), Some("block"), &schema, "s").unwrap();
        assert_eq!((conditions, version), (Some(user), None));

        assert!(apply_conditional_upsert_column(None, Some("amount"), &schema, "s").is_err());
    }

    #[test]
    fn test_validate_update_where_valid() {
        use arrow_schema::Schema;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("updated_at", DataType::Utf8, false),
            Field::new("version", DataType::Int64, false),
        ]));

        let uw = BTreeMap::from([
            ("updated_at".to_string(), ">".to_string()),
            ("version".to_string(), ">=".to_string()),
        ]);

        let result = validate_update_where(&uw, &schema, "my_sink");
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_update_where_missing_column() {
        use arrow_schema::Schema;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, false),
        ]));

        let uw = BTreeMap::from([("nonexistent".to_string(), ">".to_string())]);

        let result = validate_update_where(&uw, &schema, "my_sink");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("column 'nonexistent' not found in schema"),
            "expected column-not-found error, got: {err}"
        );
        assert!(
            err.contains("my_sink"),
            "expected sink name in error, got: {err}"
        );
    }

    #[test]
    fn test_validate_update_where_invalid_operator() {
        use arrow_schema::Schema;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, false),
        ]));

        let uw = BTreeMap::from([("value".to_string(), "LIKE".to_string())]);

        let result = validate_update_where(&uw, &schema, "my_sink");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("invalid operator 'LIKE'"),
            "expected invalid-operator error, got: {err}"
        );
        assert!(
            err.contains("my_sink"),
            "expected sink name in error, got: {err}"
        );
    }

    #[test]
    fn test_validate_update_where_all_allowed_operators() {
        use arrow_schema::Schema;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("col", DataType::Utf8, false),
        ]));

        for op in ALLOWED_UPDATE_WHERE_OPS {
            let uw = BTreeMap::from([("col".to_string(), op.to_string())]);
            let result = validate_update_where(&uw, &schema, "sink");
            assert!(result.is_ok(), "operator '{}' should be allowed", op);
        }
    }
}
