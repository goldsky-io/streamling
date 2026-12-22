use arrow_schema::SchemaRef;
use std::sync::RwLock;
use streamling_core::error::Result;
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
    current: RwLock<CastMap>,
}

impl TableCasts {
    /// The casts of the values alone, until [`Self::read_table`] or
    /// [`Self::refresh`] reads the table.
    pub fn new(
        pool: sqlx::PgPool,
        schema_name: String,
        table: String,
        columns: Vec<String>,
        original_schema: SchemaRef,
        type_options: PgTypeOptions,
        sink_name: String,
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
            current,
        }
    }

    pub fn current(&self) -> CastMap {
        self.current
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Reads the table's column types into the casts. Fails when the table
    /// lacks a column the sink writes.
    ///
    /// A catalog query that fails changes nothing: a database that is not
    /// quite Postgres must not stop a sink that needs no extra cast, and a
    /// type mismatch still shows as the error of the statement.
    pub async fn read_table(&self) -> Result<()> {
        let table_types =
            match table_column_types(&self.pool, &self.schema_name, &self.table, &self.columns)
                .await
            {
                Ok(table_types) => table_types,
                Err(error) => {
                    warn!(
                        "postgres sink '{}': could not read the column types of \"{}\".\"{}\"; \
                     writing without casts to them: {:#}",
                        self.sink_name, self.schema_name, self.table, error
                    );
                    return Ok(());
                }
            };
        PostgresQueryBuilder::require_columns(
            &self.columns,
            &table_types,
            &self.sink_name,
            &format!(r#""{}"."{}""#, self.schema_name, self.table),
        )?;
        let casts = PostgresQueryBuilder::build_table_cast_map(
            &self.original_schema,
            &self.columns,
            self.type_options,
            &table_types,
        );
        *self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = casts;
        Ok(())
    }

    /// Reads the table again after a statement failed, so that a sink heals
    /// with no restart when the cause was a column whose type was changed.
    /// The failed statement reports the error; a failure here adds nothing.
    pub async fn refresh(&self) {
        let _ = self.read_table().await;
    }
}
