use arrow_schema::SchemaRef;
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Duration;
use streamling_core::error::{Result, StreamlingError};
use streamling_core::utils::pg::{PgTypeOptions, table_column_types};
use tracing::warn;

use crate::table_providers::postgres::query_builder::{CastMap, PostgresQueryBuilder};

/// The SQL cast of each column a sink writes, kept in step with the types of
/// the destination table.
///
/// A table the sink did not create can declare another type than the sink
/// would for a text column: Postgres rejects a text parameter for a
/// `numeric`, a `timestamp` or a `jsonb` column, as it applies only
/// assignment casts on its own. Every other column, and every column of a
/// table the sink created, keeps the statement it always had.
#[derive(Debug)]
pub struct TableCasts {
    pool: sqlx::PgPool,
    schema_name: String,
    table: String,
    /// The columns the sink writes.
    columns: Vec<String>,
    original_schema: SchemaRef,
    type_options: PgTypeOptions,
    sink_name: String,
    /// Client-side bound of one read of the catalog.
    read_timeout: Duration,
    current: RwLock<CastMap>,
}

/// Whether a statement that failed with this SQLSTATE can succeed once the
/// casts follow a column whose type was changed:
/// - class `22`, data exception: the value does not fit the type it is cast
///   to (`22P02` invalid text representation, `22003` out of range, `22001`
///   too long, `22007`/`22008` date and time);
/// - `42804` datatype mismatch: the cast type cannot be assigned to the column;
/// - `42846` cannot coerce: the value has no cast to the cast type;
/// - `42883` undefined function: a DELETE has no operator to compare a key
///   with its column.
pub fn column_type_can_cause(sqlstate: &str) -> bool {
    sqlstate.starts_with("22") || matches!(sqlstate, "42804" | "42846" | "42883")
}

impl TableCasts {
    /// The casts of the values alone, until [`Self::read_table`] or
    /// [`Self::refresh_after`] reads the table.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pool: sqlx::PgPool,
        schema_name: String,
        table: String,
        columns: Vec<String>,
        original_schema: SchemaRef,
        type_options: PgTypeOptions,
        sink_name: String,
        read_timeout: Duration,
    ) -> Self {
        let current = RwLock::new(PostgresQueryBuilder::build_cast_map(
            &original_schema,
            &columns,
            type_options,
        ));
        Self {
            pool,
            schema_name,
            table,
            columns,
            original_schema,
            type_options,
            sink_name,
            read_timeout,
            current,
        }
    }

    pub fn current(&self) -> CastMap {
        self.current
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// The casts for the table as it is now; the inner error says why the
    /// catalog gave no usable answer. Fails when the table lacks a column the
    /// sink writes.
    async fn read(&self) -> Result<std::result::Result<CastMap, String>> {
        let table_types = match table_column_types(
            &self.pool,
            &self.schema_name,
            &self.table,
            &self.columns,
            self.read_timeout,
        )
        .await
        {
            Ok(table_types) => table_types,
            Err(error) => return Ok(Err(format!("{error:#}"))),
        };
        self.casts_for(&table_types)
    }

    /// [`Self::read`] for the answer `table_types` of the catalog.
    fn casts_for(
        &self,
        table_types: &HashMap<String, Option<String>>,
    ) -> Result<std::result::Result<CastMap, String>> {
        // The sink created the table or found it, so it has columns: a
        // catalog that lists none of them is not the catalog of Postgres.
        if table_types.is_empty() && !self.columns.is_empty() {
            return Ok(Err("the catalog lists none of the columns".to_string()));
        }
        PostgresQueryBuilder::require_columns(
            &self.columns,
            table_types,
            &self.sink_name,
            &format!(r#""{}"."{}""#, self.schema_name, self.table),
        )?;
        Ok(Ok(PostgresQueryBuilder::build_table_cast_map(
            &self.original_schema,
            &self.columns,
            self.type_options,
            table_types,
        )))
    }

    fn set(&self, casts: CastMap) {
        *self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = casts;
    }

    /// Reads the table's column types into the casts. Fails when the table
    /// lacks a column the sink writes.
    ///
    /// A catalog that gives no usable answer changes nothing: a database that
    /// is not quite Postgres must not stop a sink that needs no extra cast,
    /// and a type mismatch still shows as the error of the statement.
    pub async fn read_table(&self) -> Result<()> {
        match self.read().await? {
            Ok(casts) => self.set(casts),
            Err(reason) => warn!(
                "postgres sink '{}': could not read the column types of \"{}\".\"{}\"; \
                 writing without casts to them: {}",
                self.sink_name, self.schema_name, self.table, reason
            ),
        }
        Ok(())
    }

    /// Reads the table again after a statement failed with `error`, when a
    /// changed column type can be the cause, so that the sink heals with no
    /// restart. The failed statement reports the error: a read that fails
    /// here changes nothing and logs nothing.
    pub async fn refresh_after(&self, error: &StreamlingError) {
        let sqlstate = error.inner().chain().find_map(|cause| {
            cause
                .downcast_ref::<sqlx::Error>()?
                .as_database_error()?
                .code()
                .map(|code| code.into_owned())
        });
        if sqlstate.as_deref().is_some_and(column_type_can_cause)
            && let Ok(Ok(casts)) = self.read().await
        {
            self.set(casts);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use sqlx::postgres::PgPoolOptions;
    use std::sync::Arc;

    #[test]
    fn only_type_errors_read_the_table_again() {
        for sqlstate in [
            "22P02", "22003", "22001", "22007", "42804", "42846", "42883",
        ] {
            assert!(column_type_can_cause(sqlstate), "{sqlstate}");
        }
        // Connection loss, read-only failover, deadlock, missing column or
        // table, unique violation, no privilege.
        for sqlstate in [
            "08006", "25006", "40P01", "42703", "42P01", "23505", "42501", "57P01",
        ] {
            assert!(!column_type_can_cause(sqlstate), "{sqlstate}");
        }
    }

    fn casts() -> TableCasts {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(300))
            .connect_lazy("postgres://user@127.0.0.1:1/db?sslmode=disable")
            .expect("lazy pool");
        TableCasts::new(
            pool,
            "public".to_string(),
            "t".to_string(),
            vec!["id".to_string(), "note".to_string()],
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt64, false),
                Field::new("note", DataType::Utf8, true),
            ])),
            PgTypeOptions::default(),
            "sink".to_string(),
            Duration::from_millis(300),
        )
    }

    /// A catalog that lists no column of a table that exists is not the
    /// catalog of Postgres: the sink must not wait for columns there. One
    /// that lists some columns, and not all, shows a missing column.
    #[tokio::test]
    async fn a_catalog_with_no_column_is_unusable_and_one_missing_column_waits() {
        let casts = casts();
        assert!(casts.casts_for(&HashMap::new()).unwrap().is_err());

        let one = HashMap::from([("id".to_string(), Some("numeric".to_string()))]);
        let error = casts.casts_for(&one).unwrap_err();
        assert!(error.to_string().contains(r#"has no column ["note"]"#));

        let both = HashMap::from([
            ("id".to_string(), Some("numeric".to_string())),
            ("note".to_string(), Some("jsonb".to_string())),
        ]);
        let cast_map = casts.casts_for(&both).unwrap().unwrap();
        assert_eq!(cast_map["note"].as_deref(), Some("jsonb"));
        assert_eq!(cast_map["id"].as_deref(), Some("numeric(20,0)"));
    }

    /// A catalog read that fails (here: no server) leaves the casts as they
    /// were and is not an error: the sink writes on.
    #[tokio::test]
    async fn an_unusable_catalog_keeps_the_casts() {
        let casts = casts();
        let before = casts.current();
        assert_eq!(before["id"].as_deref(), Some("numeric(20,0)"));
        casts
            .read_table()
            .await
            .expect("an unusable catalog is not an error");
        assert_eq!(casts.current(), before);
    }
}
