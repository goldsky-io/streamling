use crate::data::COLUMN_NAME_OP;
use crate::error::{Result, ResultExt, StreamlingError};
use crate::types::decimal_arb::DecimalArbType;
use crate::types::decimal_arb_legacy::{LEGACY_WIDE_INT_PRECISION, legacy_wide_int_kind};
// The U256/I256 imports are gone; wide-int values flow through
// decimal_arb. Postgres NUMERIC(78, 0) source columns
// are auto-promoted to decimal_arb(78, 0) + native_int_kind=u256 in
// `postgres_type_to_arrow_field` above.
use crate::utils::parse_primary_key_columns;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use sqlx::Executor;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use streamling_config::{PostgresSinkConfig, postgres_connection_url};
use tracing::{debug, error, info, warn};

/// Manages PostgreSQL connection pool
#[derive(Clone, Debug)]
pub struct PostgresConnection {
    pool: Arc<PgPool>,
}

impl PostgresConnection {
    /// Create a new PostgreSQL connection pool from config
    pub async fn new(config: &PostgresSinkConfig) -> Result<Self> {
        Self::new_with_parallelism(config, 1).await
    }

    /// Create a new PostgreSQL connection pool sized for the given parallelism level
    pub async fn new_with_parallelism(
        config: &PostgresSinkConfig,
        parallelism: usize,
    ) -> Result<Self> {
        let port: u16 = config.port.parse().map_err(|_| {
            StreamlingError::user(format!("invalid Postgres port '{}'", config.port))
        })?;

        let url = postgres_connection_url(
            config.host.clone(),
            port,
            config.db.clone(),
            config.user.clone(),
            config.pass.clone(),
            config.sslmode.clone(),
        );

        // Scale pool size with parallelism: at least 10, or parallelism + headroom
        let max_connections = 10u32.max(parallelism as u32 + 2);

        debug!(
            "Connecting to PostgreSQL: {}@{}:{}/{} (max_connections={}, parallelism={})",
            config.user, config.host, port, config.db, max_connections, parallelism
        );

        let connect_options = PgConnectOptions::from_str(&url).map_err(|e| {
            StreamlingError::user_with_cause("invalid PostgreSQL connection URL", e)
        })?;

        // Set statement_timeout via SQL after connect (compatible with Neon and other pooled providers)
        let statement_timeout_ms = Duration::from_secs(config.statement_timeout_secs).as_millis();
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(config.pool_acquire_timeout_secs))
            .idle_timeout(Duration::from_secs(config.pool_idle_timeout_secs))
            .max_lifetime(Duration::from_secs(config.pool_max_lifetime_secs))
            .test_before_acquire(false)
            // Discard idle connections that can no longer accept writes. After a
            // primary→replica failover, pooled connections keep pointing at a
            // read-only server and every write fails with SQLSTATE 25006 until
            // the process restarts; evicting them here forces the pool to
            // reconnect, so sinks resume as soon as a writable primary is
            // reachable again. The SHOW round-trip also doubles as the liveness
            // ping `test_before_acquire` used to perform.
            .before_acquire(|conn, _meta| {
                Box::pin(async move {
                    let read_only: String = sqlx::query_scalar("SHOW transaction_read_only")
                        .fetch_one(&mut *conn)
                        .await?;
                    Ok(read_only == "off")
                })
            })
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    conn.execute(
                        format!("SET statement_timeout = {}", statement_timeout_ms).as_str(),
                    )
                    .await?;
                    Ok(())
                })
            })
            .connect_with(connect_options)
            .await
            .map_err(|e| {
                StreamlingError::retriable_with_cause("failed to connect to PostgreSQL", e)
            })?;

        Ok(Self {
            pool: Arc::new(pool),
        })
    }

    /// Get a reference to the pool
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// Execute a query on a pooled connection with an optional client-side time
/// bound, returning the number of rows affected.
///
/// The server-side `statement_timeout` cannot fire when the connection is dead
/// (e.g. a NAT/firewall silently dropped the flow after the statement was
/// sent): the client just awaits a response that will never arrive, and sqlx
/// exposes no TCP keepalive to detect it. Without this bound such an await
/// hangs the caller forever with no logs. `None` (from
/// `statement_timeout_secs = 0`) disables the bound — matching the server-side
/// "no timeout" contract.
///
/// On timeout the connection is detached from the pool and dropped rather
/// than returned: the next acquire would otherwise receive the same dead
/// socket, and sqlx's return-to-pool cleanup can itself block on it. Dropping
/// a detached connection closes the socket without any await, and the pool
/// opens a fresh replacement on the next acquire.
///
/// Delivery semantics: like every retried error on these paths (e.g. a
/// connection drop after the server committed but before the response
/// arrived), a timeout can lead to re-executing a statement that already
/// committed — at-least-once. Upsert/delete statements absorb this; callers
/// issuing plain INSERTs (no conflict target) can observe duplicates, which is
/// their pre-existing retry contract, not a property of this bound.
pub async fn execute_bounded(
    pool: &PgPool,
    query: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
    timeout: Option<Duration>,
) -> Result<u64> {
    let Some(timeout) = timeout else {
        let result = query
            .execute(pool)
            .await
            .streamling_context("failed to execute statement")?;
        return Ok(result.rows_affected());
    };

    let mut conn = pool.acquire().await.map_err(|e| {
        StreamlingError::retriable_with_cause("failed to acquire PostgreSQL connection", e)
    })?;

    match tokio::time::timeout(timeout, query.execute(&mut *conn)).await {
        Ok(result) => {
            let result = result.streamling_context("failed to execute statement")?;
            Ok(result.rows_affected())
        }
        Err(_elapsed) => {
            drop(conn.detach());
            Err(StreamlingError::retriable(format!(
                "statement did not complete within {timeout:?}; discarded the connection and will retry on a fresh one"
            )))
        }
    }
}

/// PostgreSQL type information for an Arrow field
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresTypeInfo {
    /// PostgreSQL column type for CREATE TABLE (e.g., "NUMERIC(20,0)")
    pub column_type: String,
    /// If Some, bind as String and use this SQL cast expression (e.g., "numeric(20,0)").
    /// If None, bind as native Rust type.
    pub string_cast_sql: Option<String>,
}

/// Postgres sink options that change how an Arrow type maps to a column.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PgTypeOptions {
    /// `compact_decimals`: `decimal_arb`, `Decimal128` and `Decimal256` map to
    /// unconstrained `NUMERIC`, as a declared scale would pad every value back
    /// to it.
    pub compact_decimals: bool,
    /// `native_arrays`: a list of scalars maps to a Postgres array, not `JSONB`.
    pub native_arrays: bool,
}

/// Get PostgreSQL type information for an Arrow field
/// This is the single source of truth for Arrow → PostgreSQL type mapping
pub fn get_postgres_type_info(field: &Field, options: PgTypeOptions) -> PostgresTypeInfo {
    if options.native_arrays
        && let Some(info) = native_array_type_info(field)
    {
        return info;
    }
    // A declared scale would pad every value back to it.
    if options.compact_decimals
        && (DecimalArbType::precision_scale_from_field(field).is_some()
            || matches!(
                field.data_type(),
                DataType::Decimal128(..) | DataType::Decimal256(..)
            ))
    {
        return PostgresTypeInfo {
            column_type: "NUMERIC".to_string(),
            string_cast_sql: Some("numeric".to_string()),
        };
    }
    // decimal_arb fields with the
    // `streamling.decimal_arb` extension metadata route to
    // `NUMERIC(p, s)`. Pre-checked before the LargeBinary catch-all so
    // wide-integer columns don't fall through to BYTEA.
    if let Some((precision, scale)) = DecimalArbType::precision_scale_from_field(field) {
        return PostgresTypeInfo {
            column_type: format!("NUMERIC({}, {})", precision, scale),
            string_cast_sql: Some(format!("numeric({},{})", precision, scale)),
        };
    }
    // A retired `streamling.u256` / `streamling.i256` column from a plugin
    // source: `build_projection_for_postgres` upgrades it to decimal_arb(78, 0)
    // text, so it is a NUMERIC like any other wide integer — not the BYTEA the
    // generic FixedSizeBinary arm below would pick. Without this arm the DDL
    // pass (which runs over the pre-projection schema) writes BYTEA while the
    // insert path casts to numeric(78,0), and every insert fails 42804.
    if legacy_wide_int_kind(field).is_some() {
        return PostgresTypeInfo {
            column_type: format!("NUMERIC({}, 0)", LEGACY_WIDE_INT_PRECISION),
            string_cast_sql: Some(format!("numeric({},0)", LEGACY_WIDE_INT_PRECISION)),
        };
    }

    match field.data_type() {
        // UInt64 that becomes NUMERIC(20,0) - bind as string with cast
        DataType::UInt64 => PostgresTypeInfo {
            column_type: "NUMERIC(20,0)".to_string(),
            string_cast_sql: Some("numeric(20,0)".to_string()),
        },
        // Decimal128 that becomes NUMERIC(precision, scale) - bind as string with cast
        DataType::Decimal128(precision, scale) => PostgresTypeInfo {
            column_type: format!("NUMERIC({}, {})", precision, scale),
            string_cast_sql: Some(format!("numeric({},{})", precision, scale)),
        },
        // Decimal256 that becomes NUMERIC(precision, scale) - bind as string with cast
        DataType::Decimal256(precision, scale) => PostgresTypeInfo {
            column_type: format!("NUMERIC({}, {})", precision, scale),
            string_cast_sql: Some(format!("numeric({},{})", precision, scale)),
        },
        // Nested types that become JSONB - bind as string with cast
        DataType::Struct(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Map(_, _) => PostgresTypeInfo {
            column_type: "JSONB".to_string(),
            string_cast_sql: Some("jsonb".to_string()),
        },
        // Integer types - bind as native types
        DataType::Int8 => PostgresTypeInfo {
            column_type: "SMALLINT".to_string(),
            string_cast_sql: None,
        },
        DataType::Int16 => PostgresTypeInfo {
            column_type: "SMALLINT".to_string(),
            string_cast_sql: None,
        },
        DataType::Int32 => PostgresTypeInfo {
            column_type: "INTEGER".to_string(),
            string_cast_sql: None,
        },
        DataType::Int64 => PostgresTypeInfo {
            column_type: "BIGINT".to_string(),
            string_cast_sql: None,
        },
        // Unsigned integer types (except UInt64) - bind as native types
        DataType::UInt8 => PostgresTypeInfo {
            column_type: "INTEGER".to_string(),
            string_cast_sql: None,
        },
        DataType::UInt16 => PostgresTypeInfo {
            column_type: "INTEGER".to_string(),
            string_cast_sql: None,
        },
        DataType::UInt32 => PostgresTypeInfo {
            column_type: "BIGINT".to_string(),
            string_cast_sql: None,
        },
        // Boolean - bind as native type
        DataType::Boolean => PostgresTypeInfo {
            column_type: "BOOLEAN".to_string(),
            string_cast_sql: None,
        },
        // Float types - bind as native types
        DataType::Float16 | DataType::Float32 => PostgresTypeInfo {
            column_type: "REAL".to_string(),
            string_cast_sql: None,
        },
        DataType::Float64 => PostgresTypeInfo {
            column_type: "DOUBLE PRECISION".to_string(),
            string_cast_sql: None,
        },
        // String types - bind as string, no cast needed
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => PostgresTypeInfo {
            column_type: "TEXT".to_string(),
            string_cast_sql: None,
        },
        // Binary types - bind as Vec<u8>, no cast needed
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            PostgresTypeInfo {
                column_type: "BYTEA".to_string(),
                string_cast_sql: None,
            }
        }
        // Date types - bind as string with cast
        DataType::Date32 | DataType::Date64 => PostgresTypeInfo {
            column_type: "DATE".to_string(),
            string_cast_sql: Some("date".to_string()),
        },
        // Timestamp types - bind as string with cast
        DataType::Timestamp(_, _) => PostgresTypeInfo {
            column_type: "TIMESTAMP".to_string(),
            string_cast_sql: Some("timestamp".to_string()),
        },
        // Time types - bind as string with cast
        DataType::Time32(_) | DataType::Time64(_) => PostgresTypeInfo {
            column_type: "TIME".to_string(),
            string_cast_sql: Some("time".to_string()),
        },
        // Unknown types - default to TEXT, bind as string
        _ => {
            warn!(
                "Unmapped Arrow type {:?} for column '{}', defaulting to TEXT",
                field.data_type(),
                field.name()
            );
            PostgresTypeInfo {
                column_type: "TEXT".to_string(),
                string_cast_sql: None,
            }
        }
    }
}

/// The element field of a `List`, `LargeList` or `FixedSizeList` field.
fn list_element(data_type: &DataType) -> Option<&Field> {
    match data_type {
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _) => Some(element),
        _ => None,
    }
}

/// The Postgres array type of a one-dimensional list of scalars, as Mirror
/// creates it: `ARRAY<T>` → `<pg type of T>[]`, with the element mapped like a
/// top-level column of that type, except that a decimal element is plain
/// `NUMERIC` (Mirror's `numeric[]`), as a declared scale would pad the trimmed
/// element text back to it, and every binary element is `BYTEA`. `None` for
/// any other field: a list of structs or maps stays `JSONB`, and
/// [`validate_native_arrays`] rejects the rest.
pub fn native_array_type_info(field: &Field) -> Option<PostgresTypeInfo> {
    let element = list_element(field.data_type())?;
    let element_type = match element.data_type() {
        DataType::Struct(_) | DataType::Map(_, _) => return None,
        data_type if list_element(data_type).is_some() => return None,
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
            if DecimalArbType::precision_scale_from_field(element).is_none() =>
        {
            "BYTEA".to_string()
        }
        _ => {
            get_postgres_type_info(
                element,
                PgTypeOptions {
                    compact_decimals: true,
                    native_arrays: false,
                },
            )
            .column_type
        }
    };
    let column_type = format!("{element_type}[]");
    Some(PostgresTypeInfo {
        string_cast_sql: Some(column_type.to_lowercase()),
        column_type,
    })
}

/// Lists `native_arrays` cannot write fail at plan time, not at write time:
/// - a list of lists of scalars, as Postgres rejects a ragged or null-inner
///   multidimensional literal and the sink would retry forever (a list of
///   lists of structs or maps stays `JSONB`);
/// - a list of retired `streamling.u256` / `streamling.i256` elements, which
///   only a scalar column upgrades to `decimal_arb`.
pub fn validate_native_arrays(schema: &Schema, sink_name: &str) -> Result<()> {
    for field in schema.fields() {
        let Some(element) = list_element(field.data_type()) else {
            continue;
        };
        let mut leaf = element;
        while let Some(inner) = list_element(leaf.data_type()) {
            leaf = inner;
        }
        let problem = if legacy_wide_int_kind(element).is_some() {
            "a list of retired u256/i256 values"
        } else if !std::ptr::eq(leaf, element)
            && !matches!(leaf.data_type(), DataType::Struct(_) | DataType::Map(_, _))
        {
            "a list of lists"
        } else {
            continue;
        };
        return Err(StreamlingError::user(format!(
            "postgres sink '{sink_name}': column '{}' is {problem}, which native_arrays \
             does not support; only one-dimensional lists of scalars, structs or maps \
             are written",
            field.name()
        )));
    }
    Ok(())
}

/// Convert Arrow Field to PostgreSQL type string
pub fn arrow_field_to_postgres_type(field: &Field) -> String {
    get_postgres_type_info(field, PgTypeOptions::default()).column_type
}

/// Parse the precision and scale out of a parameterised PostgreSQL `NUMERIC(p, s)`
/// or `DECIMAL(p, s)` type string. Returns `(precision, scale)` where `precision`
/// is `u32` to accommodate the full `decimal_arb` range.
fn parse_numeric_params(pg_type_lower: &str, pg_type: &str) -> Result<(u32, i32)> {
    let params_start = pg_type_lower.find('(').ok_or_else(|| {
        StreamlingError::user(format!(
            "invalid PostgreSQL type '{}': missing opening parenthesis",
            pg_type
        ))
    })?;
    let params_end = pg_type_lower.rfind(')').ok_or_else(|| {
        StreamlingError::user(format!(
            "invalid PostgreSQL type '{}': missing closing parenthesis",
            pg_type
        ))
    })?;
    let params_str = &pg_type_lower[params_start + 1..params_end];
    let parts: Vec<&str> = params_str.split(',').collect();

    let precision = parts[0].trim().parse::<u32>().map_err(|_| {
        StreamlingError::user(format!(
            "invalid precision in PostgreSQL type '{}'",
            pg_type
        ))
    })?;
    let scale = if parts.len() > 1 {
        parts[1].trim().parse::<i32>().map_err(|_| {
            StreamlingError::user(format!("invalid scale in PostgreSQL type '{}'", pg_type))
        })?
    } else {
        0
    };
    Ok((precision, scale))
}

/// Convert PostgreSQL type string to Arrow `DataType`.
///
/// Routing for `NUMERIC(p, s)` / `DECIMAL(p, s)`:
/// - `p ≤ 38`            → `Decimal128(p, s)`
/// - `38 < p ≤ 76`       → `Decimal256(p, s)`
/// - `p > 76`            → `LargeBinary` (the storage type for `streamling.decimal_arb`)
///
/// The `LargeBinary` variant carries no per-`Field` extension metadata; if you
/// need a complete `Field` with `decimal_arb` metadata attached, call
/// [`postgres_type_to_arrow_field`] instead. Without that metadata downstream
/// consumers will see the column as plain bytes, not a numeric value.
pub fn postgres_type_to_arrow_type(pg_type: &str) -> Result<DataType> {
    let pg_type_lower = pg_type.to_lowercase();
    let base_type = pg_type_lower
        .split('(')
        .next()
        .unwrap_or(&pg_type_lower)
        .trim();

    match base_type {
        "text" | "varchar" | "char" => Ok(DataType::Utf8),
        "smallint" => Ok(DataType::Int16),
        "integer" | "int" => Ok(DataType::Int32),
        "bigint" => Ok(DataType::Int64),
        "real" => Ok(DataType::Float32),
        "double precision" | "float" => Ok(DataType::Float64),
        "boolean" | "bool" => Ok(DataType::Boolean),
        "bytea" => Ok(DataType::Binary),
        "date" => Ok(DataType::Date32),
        "timestamp" | "timestamptz" => Ok(DataType::Timestamp(
            arrow_schema::TimeUnit::Microsecond,
            None,
        )),
        "jsonb" | "json" => Ok(DataType::Utf8),
        "numeric" | "decimal" => {
            if pg_type_lower.contains('(') {
                let (precision, scale) = parse_numeric_params(&pg_type_lower, pg_type)?;
                if precision > 76 {
                    // Storage type only — caller must attach extension metadata
                    // via `postgres_type_to_arrow_field` to make this a full
                    // `decimal_arb` field.
                    return Ok(DecimalArbType::new());
                }
                // Postgres allows any scale in [-1000, 1000]; Arrow decimals
                // carry it as i8. `scale as i8` turned NUMERIC(76, 500) into
                // Decimal256(76, -12) and corrupted every value.
                let scale = i8::try_from(scale).map_err(|_| {
                    StreamlingError::user(format!(
                        "unsupported PostgreSQL type '{}': scale {} is outside the range Arrow \
                         decimals support (-128..=127)",
                        pg_type, scale
                    ))
                })?;
                if precision <= 38 {
                    Ok(DataType::Decimal128(precision as u8, scale))
                } else {
                    Ok(DataType::Decimal256(precision as u8, scale))
                }
            } else {
                // Default precision and scale for NUMERIC without parameters
                Ok(DataType::Decimal128(38, 9))
            }
        }
        _ => Err(StreamlingError::user(format!(
            "unsupported PostgreSQL type: {}",
            pg_type
        ))),
    }
}

/// True when `e` is Postgres reporting a lost `CREATE ... IF NOT EXISTS` race.
///
/// `IF NOT EXISTS` is not atomic against concurrent creation: two sessions can
/// both pass the existence check, and the loser surfaces either a
/// duplicate-object error (42P06 duplicate_schema / 42P07 duplicate_table /
/// 42710 duplicate_object) or a unique violation on a system catalog index
/// (23505, e.g. `pg_namespace_nspname_index`). For a CREATE statement those
/// all mean the same thing — the object exists, which is the caller's desired
/// postcondition. Any multi-sink pipeline sharing a schema can lose this race
/// on first deploy, so callers must treat it as success. Only meaningful for
/// errors returned by CREATE statements: 23505 from anything else is a real
/// conflict.
pub fn creation_race_lost(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| matches!(code.as_ref(), "23505" | "42P06" | "42P07" | "42710"))
}

/// Like [`postgres_type_to_arrow_type`] but returns a complete `Field` with
/// the appropriate metadata attached. For `NUMERIC(p, s)` with `p > 76` this
/// is the only path that produces a usable `decimal_arb` column — callers
/// that just need a `DataType` will see `LargeBinary` without metadata,
/// which is not a `decimal_arb` field per [`DecimalArbType::is_decimal_arb_field`].
pub fn postgres_type_to_arrow_field(pg_type: &str, name: &str, nullable: bool) -> Result<Field> {
    let pg_type_lower = pg_type.to_lowercase();
    let base_type = pg_type_lower
        .split('(')
        .next()
        .unwrap_or(&pg_type_lower)
        .trim();

    if (base_type == "numeric" || base_type == "decimal") && pg_type_lower.contains('(') {
        let (precision, scale) = parse_numeric_params(&pg_type_lower, pg_type)?;
        if precision > 76 {
            if scale < 0 {
                return Err(StreamlingError::user(format!(
                    "decimal_arb does not support negative scale (PostgreSQL type '{}', scale {})",
                    pg_type, scale,
                )));
            }
            let field = DecimalArbType::field(name, precision, scale as u32, nullable)?;
            // NUMERIC(78, 0) is the conventional unsigned
            // 256-bit storage shape (Ethereum uint256 in blockchain data).
            // Stamp the u256 hint so ClickHouse sinks downstream can emit
            // UInt256 natively (preserving storage compactness on existing
            // wide-int tables). Postgres NUMERIC has no native unsigned
            // distinction, so there is no equivalent i256 path on this
            // side.
            if precision == 78 && scale == 0 {
                return DecimalArbType::with_native_int_kind(
                    field,
                    crate::types::decimal_arb::NativeIntKind::U256,
                );
            }
            return Ok(field);
        }
    }

    let data_type = postgres_type_to_arrow_type(pg_type)?;
    Ok(Field::new(name, data_type, nullable))
}

/// Whether `sql`, a `SELECT EXISTS (...)` over `names`, finds a row. The
/// query compares each as `name`: Postgres stores an identifier cut to 63
/// bytes, as `CREATE` does with a longer one.
///
/// A query that fails answers `false`: the caller then runs its
/// `CREATE ... IF NOT EXISTS`, which is all it did before this check, and
/// that statement reports what is wrong with the database.
async fn catalog_entry_exists(pool: &PgPool, sql: &str, names: &[&str]) -> bool {
    let mut query = sqlx::query_scalar::<_, bool>(sql);
    for name in names {
        query = query.bind(*name);
    }
    query.fetch_one(pool).await.unwrap_or_else(|e| {
        debug!(
            "could not look up {} in the catalog; running CREATE IF NOT EXISTS: {}",
            names.join("."),
            e
        );
        false
    })
}

/// For each of `columns` that `schema.table` has, by the name given in
/// `columns`: the type a text parameter must be cast to for that column, as
/// `pg_catalog.format_type` names it, or `None` when the statement needs no
/// cast or a cast is not safe.
///
/// Names are compared as `name`: Postgres stores an identifier cut to 63
/// bytes, and the statements that quote the full name reach that column.
///
/// An explicit cast must never store a value that the assignment to the
/// column alone rejects or keeps whole:
/// - the typmod is `-1`, not the column's own, as a cast to
///   `character varying(3)` truncates a longer value without an error (`-1`,
///   not `NULL`, as `format_type(bpchar, NULL)` is `character`, which is
///   `character(1)` in a cast);
/// - a domain gives its base type, as a cast to a domain over a limited type
///   truncates too; an array of domains gets no cast;
/// - a string type gets no cast (text is assigned to it as it is), nor do
///   `bytea` and `"char"`, whose input accepts any text and would store
///   other data than was sent.
///
/// The read is bounded by `timeout` as [`execute_bounded`] bounds a
/// statement: a peer that stopped responding costs the connection, not the
/// sink.
pub async fn table_column_types(
    pool: &PgPool,
    schema: &str,
    table: &str,
    columns: &[String],
    timeout: Duration,
) -> Result<HashMap<String, Option<String>>> {
    let mut conn = pool.acquire().await.map_err(|e| {
        StreamlingError::retriable_with_cause("failed to acquire PostgreSQL connection", e)
    })?;
    let query = sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT w.name, \
           CASE WHEN b.typcategory = 'S' \
                  OR b.oid IN ('bytea'::regtype, '\"char\"'::regtype) \
                  OR EXISTS (SELECT 1 FROM pg_catalog.pg_type e \
                             WHERE e.oid = b.typelem AND e.typtype = 'd') \
                THEN NULL ELSE pg_catalog.format_type(b.oid, -1) END \
         FROM unnest($3::text[]) AS w(name) \
         JOIN pg_catalog.pg_attribute a ON a.attname = w.name::name \
         JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         CROSS JOIN LATERAL ( \
           WITH RECURSIVE t(oid) AS ( \
             SELECT a.atttypid \
             UNION ALL \
             SELECT ty.typbasetype FROM t \
             JOIN pg_catalog.pg_type ty ON ty.oid = t.oid WHERE ty.typtype = 'd') \
           SELECT ty.oid, ty.typcategory, ty.typelem FROM t \
           JOIN pg_catalog.pg_type ty ON ty.oid = t.oid WHERE ty.typtype <> 'd') b \
         WHERE n.nspname = $1::name AND c.relname = $2::name \
           AND a.attnum > 0 AND NOT a.attisdropped",
    )
    .bind(schema)
    .bind(table)
    .bind(columns);
    let Ok(rows) = tokio::time::timeout(timeout, query.fetch_all(&mut *conn)).await else {
        drop(conn.detach());
        return Err(StreamlingError::retriable(format!(
            "the column types of table '{schema}.{table}' were not read within {timeout:?}; \
             discarded the connection"
        )));
    };
    let rows = rows.map_err(|e| {
        StreamlingError::retriable_with_cause(
            format!("failed to read the column types of table '{schema}.{table}'"),
            e,
        )
    })?;
    Ok(rows.into_iter().collect())
}

/// Create schema and table if they don't exist.
///
/// Each `CREATE` runs only for an absent object: Postgres checks the `CREATE`
/// privilege before `IF NOT EXISTS`, so a user without it could not write to
/// a schema and a table that are already there.
pub async fn create_schema_and_table_if_needed(
    pool: &PgPool,
    schema: &str,
    table: &str,
    source_schema: &SchemaRef,
    primary_key: Option<&String>,
    append_only_mode: bool,
    checkpoint_truncation: bool,
    type_options: PgTypeOptions,
) -> Result<()> {
    let schema_exists = catalog_entry_exists(
        pool,
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1::name)",
        &[schema],
    )
    .await;
    if !schema_exists {
        let schema_sql = format!(r#"CREATE SCHEMA IF NOT EXISTS "{}""#, schema);
        match sqlx::query(&schema_sql).execute(pool).await {
            Ok(_) => {}
            Err(e) if creation_race_lost(&e) => {
                debug!(
                    "schema '{}' already exists (lost a concurrent creation race); continuing",
                    schema
                );
            }
            Err(e) => {
                return Err(StreamlingError::retriable_with_cause(
                    format!("failed to create schema '{}'", schema),
                    e,
                ));
            }
        }
    }

    // Create table if needed
    let mut cols: Vec<String> = Vec::new();
    let mut has_gs_op_column = false;
    for f in source_schema.fields() {
        if f.name() == COLUMN_NAME_OP {
            has_gs_op_column = true;
            if !append_only_mode {
                // Omit _gs_op for normal sinks (only used for determining operation type)
                continue;
            }
        }
        let col_type = get_postgres_type_info(f, type_options).column_type;
        cols.push(format!(r#""{}" {}"#, f.name(), col_type));
    }

    // For append-only mode, ensure _gs_op column exists
    if append_only_mode && !has_gs_op_column {
        cols.push(format!(r#""{}" TEXT NOT NULL"#, COLUMN_NAME_OP));
    }

    // Add _gs_checkpoint_epoch column for checkpoint truncation
    if checkpoint_truncation {
        cols.push(r#""_gs_checkpoint_epoch" BIGINT NOT NULL DEFAULT 0"#.to_string());
    }

    let mut table_parts = vec![cols.join(", ")];
    if let Some(primary_key_str) = primary_key {
        let mut keys: Vec<String> = parse_primary_key_columns(primary_key_str)
            .iter()
            .map(|k| format!(r#""{}""#, k))
            .collect();

        // For append-only mode, add _gs_op to primary key for composite key
        if append_only_mode {
            keys.push(format!(r#""{}""#, COLUMN_NAME_OP));
        }

        if !keys.is_empty() {
            table_parts.push(format!("PRIMARY KEY ({})", keys.join(", ")));
        }
    }

    let create_table_sql = format!(
        r#"CREATE TABLE IF NOT EXISTS "{}"."{}" ({})"#,
        schema,
        table,
        table_parts.join(", ")
    );

    // Any relation of this name makes `CREATE TABLE IF NOT EXISTS` a no-op.
    let table_exists = catalog_entry_exists(
        pool,
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1::name AND c.relname = $2::name)",
        &[schema, table],
    )
    .await;
    if !table_exists {
        debug!("Creating PostgreSQL table: {}", create_table_sql);

        match sqlx::query(&create_table_sql).execute(pool).await {
            Ok(_) => {}
            Err(e) if creation_race_lost(&e) => {
                debug!(
                    "table '{}.{}' already exists (lost a concurrent creation race); continuing",
                    schema, table
                );
            }
            Err(e) => {
                return Err(StreamlingError::retriable_with_cause(
                    format!("failed to create table '{}.{}'", schema, table),
                    e,
                ));
            }
        }
    }

    // Create index on _gs_checkpoint_epoch for efficient truncation
    if checkpoint_truncation {
        let index_name = format!("idx_{}_checkpoint_epoch", table);
        let create_index_sql = format!(
            r#"CREATE INDEX IF NOT EXISTS "{}" ON "{}"."{}" ("_gs_checkpoint_epoch")"#,
            index_name, schema, table
        );

        debug!("Creating checkpoint epoch index: {}", create_index_sql);

        match sqlx::query(&create_index_sql).execute(pool).await {
            Ok(_) => {}
            Err(e) if creation_race_lost(&e) => {
                debug!(
                    "index '{}' on '{}.{}' already exists (lost a concurrent creation race); continuing",
                    index_name, schema, table
                );
            }
            Err(e) => {
                return Err(StreamlingError::retriable_with_cause(
                    format!(
                        "failed to create index '{}' on table '{}.{}'",
                        index_name, schema, table
                    ),
                    e,
                ));
            }
        }
    }

    Ok(())
}

/// Truncate finalized checkpoint data from the table
/// This is a best-effort operation - errors are logged but don't fail the pipeline
///
/// The DELETE runs inline in the sink's batch loop, so it carries the same
/// client-side bound as data statements (`execute_bounded`) — an unbounded
/// await here would wedge the sink exactly like a hung INSERT.
pub async fn truncate_finalized_checkpoint_data(
    pool: &PgPool,
    schema: &str,
    table: &str,
    finalized_epoch: u64,
    statement_timeout: Option<Duration>,
) -> Result<()> {
    let delete_sql = format!(
        r#"DELETE FROM "{}"."{}" WHERE "_gs_checkpoint_epoch" <= $1"#,
        schema, table
    );

    debug!(
        "Truncating landing table {}.{} for epochs <= {}",
        schema, table, finalized_epoch
    );

    let query = sqlx::query(&delete_sql).bind(finalized_epoch as i64);
    match execute_bounded(pool, query, statement_timeout).await {
        Ok(rows_deleted) => {
            info!(
                "Truncated {} rows from {}.{} for epoch {}",
                rows_deleted, schema, table, finalized_epoch
            );
            Ok(())
        }
        Err(e) => {
            // Log error but don't fail the pipeline - truncation is best-effort cleanup
            error!(
                "Failed to truncate landing table {}.{} for epoch {}: {}",
                schema, table, finalized_epoch, e
            );
            Ok(()) // Return Ok to not block the pipeline
        }
    }
}

/// Override schema for PostgreSQL inserts: convert nested types to Utf8
/// (decimal_arb columns are handled separately via `build_projection_for_postgres`).
pub fn override_schema_for_postgres_insert(source_schema: &SchemaRef) -> Schema {
    let fields: Vec<Field> = source_schema
        .fields()
        .iter()
        .map(|f| {
            if matches!(
                f.data_type(),
                DataType::Struct(_)
                    | DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(_, _)
                    | DataType::Map(_, _)
            ) {
                // Serialize nested types to JSON strings for insert (server casts to JSONB)
                Field::new(f.name(), DataType::Utf8, f.is_nullable())
            } else {
                f.as_ref().clone()
            }
        })
        .collect();
    Schema::new(fields)
}

/// Minimal fake PostgreSQL server: completes the startup handshake, then
/// never responds to anything else while still reading (and ACKing) the
/// client's bytes. This models a peer that died silently mid-connection —
/// the client's write succeeds and its read waits forever, which is
/// exactly the state that used to hang the sink with no logs.
#[cfg(test)]
pub(crate) async fn spawn_silent_postgres()
-> (std::net::SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    let (addr, connections, _received) = spawn_silent_postgres_recording().await;
    (addr, connections)
}

/// [`spawn_silent_postgres`], also returning every byte the server received
/// after the startup handshake (e.g. session setup SQL from `after_connect`).
#[cfg(test)]
pub(crate) async fn spawn_silent_postgres_recording() -> (
    std::net::SocketAddr,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::Mutex<Vec<u8>>>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let received = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = received.clone();

    // Sanctioned: test-only fake server; dies with the test runtime.
    #[allow(clippy::disallowed_methods)]
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            let recorder = recorder.clone();

            #[allow(clippy::disallowed_methods)]
            tokio::spawn(async move {
                // Read the client's StartupMessage (length-prefixed, no type byte).
                let mut len_buf = [0u8; 4];
                if socket.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = (u32::from_be_bytes(len_buf) as usize).saturating_sub(4);
                let mut body = vec![0u8; len];
                if socket.read_exact(&mut body).await.is_err() {
                    return;
                }

                let mut reply: Vec<u8> = Vec::new();
                // AuthenticationOk
                reply.extend([b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
                // ParameterStatus messages the client parses during connect
                for (key, value) in [
                    ("server_version", "14.0"),
                    ("client_encoding", "UTF8"),
                    ("DateStyle", "ISO, MDY"),
                ] {
                    let payload_len = 4 + key.len() + 1 + value.len() + 1;
                    reply.push(b'S');
                    reply.extend((payload_len as u32).to_be_bytes());
                    reply.extend(key.as_bytes());
                    reply.push(0);
                    reply.extend(value.as_bytes());
                    reply.push(0);
                }
                // BackendKeyData
                reply.extend([b'K', 0, 0, 0, 12]);
                reply.extend(1234u32.to_be_bytes());
                reply.extend(5678u32.to_be_bytes());
                // ReadyForQuery (idle)
                reply.extend([b'Z', 0, 0, 0, 5, b'I']);
                if socket.write_all(&reply).await.is_err() {
                    return;
                }

                // Handshake complete. Play dead: keep draining client bytes
                // so writes succeed, but never send another byte back.
                let mut sink_buf = [0u8; 4096];
                while let Ok(n @ 1..) = socket.read(&mut sink_buf).await {
                    recorder
                        .lock()
                        .expect("recorder lock")
                        .extend_from_slice(&sink_buf[..n]);
                }
            });
        }
    });

    (addr, connections, received)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;
    use std::sync::Arc;

    #[test]
    fn test_boolean_type() {
        let field = Field::new("flag", DataType::Boolean, false);
        assert_eq!(arrow_field_to_postgres_type(&field), "BOOLEAN");
    }

    #[test]
    fn test_int_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("i8", DataType::Int8, false)),
            "SMALLINT"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("i16", DataType::Int16, false)),
            "SMALLINT"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("i32", DataType::Int32, false)),
            "INTEGER"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("i64", DataType::Int64, false)),
            "BIGINT"
        );
    }

    #[test]
    fn test_uint_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("u8", DataType::UInt8, false)),
            "INTEGER"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("u16", DataType::UInt16, false)),
            "INTEGER"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("u32", DataType::UInt32, false)),
            "BIGINT"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("u64", DataType::UInt64, false)),
            "NUMERIC(20,0)"
        );
    }

    #[test]
    fn test_float_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("f32", DataType::Float32, false)),
            "REAL"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("f64", DataType::Float64, false)),
            "DOUBLE PRECISION"
        );
    }

    #[test]
    fn test_string_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("text", DataType::Utf8, false)),
            "TEXT"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("large_text", DataType::LargeUtf8, false)),
            "TEXT"
        );
    }

    #[test]
    fn test_binary_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("bin", DataType::Binary, false)),
            "BYTEA"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("large_bin", DataType::LargeBinary, false)),
            "BYTEA"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new(
                "fixed_bin",
                DataType::FixedSizeBinary(32),
                false
            )),
            "BYTEA"
        );
    }

    /// The DDL pass runs over the pre-projection schema, where a plugin's
    /// retired `streamling.u256` column is still `FixedSizeBinary(32)`. It has
    /// to agree with the insert path, which casts that column to
    /// `numeric(78,0)`; BYTEA here means every insert fails with 42804.
    #[test]
    fn legacy_wide_int_is_numeric_not_bytea() {
        for ext in ["streamling.u256", "streamling.i256"] {
            let field = Field::new("balance", DataType::FixedSizeBinary(32), true).with_metadata(
                std::collections::HashMap::from([(
                    "ARROW:extension:name".to_string(),
                    ext.to_string(),
                )]),
            );
            let info = get_postgres_type_info(&field, PgTypeOptions::default());
            assert_eq!(info.column_type, "NUMERIC(78, 0)", "{ext}");
            assert_eq!(
                info.string_cast_sql,
                Some("numeric(78,0)".to_string()),
                "{ext}"
            );
        }
    }

    #[test]
    fn test_decimal_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("dec128", DataType::Decimal128(10, 2), false)),
            "NUMERIC(10, 2)"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("dec256", DataType::Decimal256(20, 4), false)),
            "NUMERIC(20, 4)"
        );
    }

    #[test]
    fn test_date_types() {
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("date32", DataType::Date32, false)),
            "DATE"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new("date64", DataType::Date64, false)),
            "DATE"
        );
    }

    #[test]
    fn test_timestamp_type() {
        let field = Field::new(
            "ts",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Second, None),
            false,
        );
        assert_eq!(arrow_field_to_postgres_type(&field), "TIMESTAMP");
    }

    #[test]
    fn test_nested_types() {
        let empty_fields: Vec<Field> = vec![];
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new(
                "struct",
                DataType::Struct(empty_fields.into()),
                false
            )),
            "JSONB"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new(
                "list",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
                false
            )),
            "JSONB"
        );
        assert_eq!(
            arrow_field_to_postgres_type(&Field::new(
                "map",
                DataType::Map(Arc::new(Field::new("key", DataType::Utf8, false)), false),
                false
            )),
            "JSONB"
        );
    }

    fn list_of(element: Field) -> Field {
        Field::new("c", DataType::List(Arc::new(element)), true)
    }

    fn native_arrays() -> PgTypeOptions {
        PgTypeOptions {
            compact_decimals: false,
            native_arrays: true,
        }
    }

    #[test]
    fn native_arrays_map_scalar_lists_to_postgres_arrays() {
        let cases = [
            (DataType::Utf8, "TEXT[]", "text[]"),
            (DataType::LargeUtf8, "TEXT[]", "text[]"),
            (DataType::Int64, "BIGINT[]", "bigint[]"),
            (DataType::Int32, "INTEGER[]", "integer[]"),
            (DataType::Int16, "SMALLINT[]", "smallint[]"),
            (DataType::Boolean, "BOOLEAN[]", "boolean[]"),
            (DataType::Float32, "REAL[]", "real[]"),
            (
                DataType::Float64,
                "DOUBLE PRECISION[]",
                "double precision[]",
            ),
            (DataType::Binary, "BYTEA[]", "bytea[]"),
            (DataType::Date32, "DATE[]", "date[]"),
            (
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                "TIMESTAMP[]",
                "timestamp[]",
            ),
            (DataType::Decimal128(10, 2), "NUMERIC[]", "numeric[]"),
            (DataType::UInt64, "NUMERIC(20,0)[]", "numeric(20,0)[]"),
        ];
        for (element, column_type, cast) in cases {
            let item = Field::new("item", element.clone(), true);
            for field in [
                list_of(item.clone()),
                Field::new("c", DataType::LargeList(Arc::new(item.clone())), true),
                Field::new("c", DataType::FixedSizeList(Arc::new(item), 2), true),
            ] {
                let info = get_postgres_type_info(&field, native_arrays());
                assert_eq!(info.column_type, column_type, "{element:?}");
                assert_eq!(info.string_cast_sql.as_deref(), Some(cast), "{element:?}");
            }
        }
    }

    /// Mirror creates a decimal array as plain `numeric[]`; a `numeric(p, s)[]`
    /// cast would pad the trimmed element text back to the declared scale.
    #[test]
    fn native_arrays_map_every_decimal_element_to_plain_numeric() {
        for element in [
            Field::new("item", DataType::Decimal128(38, 18), true),
            Field::new("item", DataType::Decimal256(76, 38), true),
            DecimalArbType::field("item", 100, 18, true).unwrap(),
        ] {
            for compact_decimals in [false, true] {
                let info = get_postgres_type_info(
                    &list_of(element.clone()),
                    PgTypeOptions {
                        compact_decimals,
                        native_arrays: true,
                    },
                );
                assert_eq!(info.column_type, "NUMERIC[]", "{element:?}");
                assert_eq!(info.string_cast_sql.as_deref(), Some("numeric[]"));
            }
        }
    }

    fn strukt_and_map() -> [DataType; 2] {
        [
            DataType::Struct(vec![Field::new("a", DataType::Int64, true)].into()),
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Utf8, true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
        ]
    }

    fn rejection(column: Field) -> String {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false), column]);
        validate_native_arrays(&schema, "out")
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn native_arrays_reject_a_list_of_lists_of_scalars_naming_the_column() {
        let inner = |data_type: DataType| Field::new("item", data_type, true);
        let text = Arc::new(inner(DataType::Utf8));
        for nested in [
            DataType::List(text.clone()),
            DataType::LargeList(text.clone()),
            DataType::FixedSizeList(text.clone(), 2),
            DataType::List(Arc::new(inner(DataType::List(text)))),
        ] {
            let err = rejection(Field::new(
                "matrix",
                DataType::List(Arc::new(inner(nested))),
                true,
            ));
            assert!(err.contains("'matrix'") && err.contains("'out'"), "{err}");
        }
        let flat = Schema::new(vec![list_of(Field::new("item", DataType::Utf8, true))]);
        assert!(validate_native_arrays(&flat, "out").is_ok());
    }

    /// Structs and maps stay `JSONB` however deep they sit in lists.
    #[test]
    fn native_arrays_keep_a_list_of_lists_of_structs_or_maps_as_jsonb() {
        for leaf in strukt_and_map() {
            let field = list_of(Field::new(
                "item",
                DataType::List(Arc::new(Field::new("item", leaf, true))),
                true,
            ));
            assert!(validate_native_arrays(&Schema::new(vec![field.clone()]), "out").is_ok());
            assert_eq!(
                get_postgres_type_info(&field, native_arrays()).column_type,
                "JSONB"
            );
        }
    }

    /// Every binary element is written as `\x..` text, so it must be `bytea[]`.
    #[test]
    fn native_arrays_map_every_binary_element_to_bytea() {
        for element in [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::FixedSizeBinary(16),
        ] {
            let info = get_postgres_type_info(
                &list_of(Field::new("item", element.clone(), true)),
                native_arrays(),
            );
            assert_eq!(info.column_type, "BYTEA[]", "{element:?}");
            assert_eq!(info.string_cast_sql.as_deref(), Some("bytea[]"));
        }
    }

    /// A retired u256/i256 element would be cast to `numeric(78,0)[]` but
    /// written as `\x..` text; only a scalar column is upgraded to decimal_arb.
    #[test]
    fn native_arrays_reject_a_legacy_wide_int_element_naming_the_column() {
        for kind in ["streamling.u256", "streamling.i256"] {
            let element = Field::new("item", DataType::FixedSizeBinary(32), true).with_metadata(
                std::collections::HashMap::from([(
                    "ARROW:extension:name".to_string(),
                    kind.to_string(),
                )]),
            );
            let err = rejection(Field::new(
                "balances",
                DataType::List(Arc::new(element)),
                true,
            ));
            assert!(err.contains("'balances'") && err.contains("'out'"), "{err}");
        }
    }

    #[test]
    fn native_arrays_keep_structs_maps_and_lists_of_them_as_jsonb() {
        let strukt = DataType::Struct(vec![Field::new("a", DataType::Int64, true)].into());
        let map = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        for field in [
            Field::new("c", strukt.clone(), true),
            Field::new("c", map.clone(), true),
            list_of(Field::new("item", strukt, true)),
            list_of(Field::new("item", map, true)),
        ] {
            let info = get_postgres_type_info(&field, native_arrays());
            assert_eq!(info.column_type, "JSONB", "{:?}", field.data_type());
            assert_eq!(info.string_cast_sql.as_deref(), Some("jsonb"));
        }
    }

    #[test]
    fn lists_stay_jsonb_without_native_arrays() {
        let field = list_of(Field::new("item", DataType::Utf8, true));
        let info = get_postgres_type_info(&field, PgTypeOptions::default());
        assert_eq!(info.column_type, "JSONB");
        assert_eq!(info.string_cast_sql.as_deref(), Some("jsonb"));
    }

    // The U256/I256 → NUMERIC(78, 0) tests were deleted along with the
    // retired types. Wide-integer fields now arrive as decimal_arb
    // and route through the decimal_arb branch in get_postgres_type_info.
    #[test]
    fn numeric_scale_outside_i8_is_an_error_not_a_truncation() {
        let err = postgres_type_to_arrow_type("numeric(76, 500)")
            .unwrap_err()
            .to_string();
        assert!(err.contains("scale 500"), "{err}");
        assert_eq!(
            postgres_type_to_arrow_type("numeric(76, 18)").unwrap(),
            DataType::Decimal256(76, 18)
        );
        assert_eq!(
            postgres_type_to_arrow_type("numeric(10, -2)").unwrap(),
            DataType::Decimal128(10, -2)
        );
    }

    #[test]
    fn test_decimal_arb_78_0_maps_to_numeric_78_0() {
        let field =
            crate::types::decimal_arb::DecimalArbType::field("amount", 78, 0, false).unwrap();
        assert_eq!(arrow_field_to_postgres_type(&field), "NUMERIC(78, 0)");
    }

    #[test]
    fn test_unknown_type_defaults_to_text() {
        // Using a type that's not explicitly handled
        let field = Field::new(
            "unknown",
            DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime),
            false,
        );
        assert_eq!(arrow_field_to_postgres_type(&field), "TEXT");
    }

    use sqlx::postgres::PgPoolOptions;
    use std::sync::atomic::Ordering;

    /// Reproduces the silent-hang bug: without the client-side bound in
    /// `execute_bounded`, executing a statement against a peer that stopped
    /// responding awaits forever (no error, no retry, no log). With the bound
    /// it must fail retriable within the timeout, discard the dead connection
    /// (releasing its pool permit), and get a fresh physical connection on
    /// every subsequent attempt — the third attempt exists to catch a
    /// permit-leak regression (a plain drop instead of detach strands the
    /// permit in a background return-to-pool ping and exhausts a 2-connection
    /// pool by attempt 3).
    #[tokio::test]
    async fn test_bounded_execute_times_out_and_discards_dead_connection() {
        let bound = Duration::from_millis(300);
        let (addr, connections) = spawn_silent_postgres().await;
        let url = format!(
            "postgres://user@{}:{}/db?sslmode=disable",
            addr.ip(),
            addr.port()
        );
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy(&url)
            .expect("lazy pool");

        for attempt in 1..=3u32 {
            let started = std::time::Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                execute_bounded(&pool, sqlx::query("SELECT 1"), Some(bound)),
            )
            .await
            .unwrap_or_else(|_| panic!("attempt {attempt} must not hang on a silent server"));

            let err = result.expect_err("must time out against a silent server");
            assert!(err.is_retriable(), "timeout must be retriable: {err:?}");
            // Distinguish a genuine statement timeout from an acquire failure:
            // the bound must actually elapse and produce the timeout message.
            assert!(
                format!("{err:?}").contains("did not complete within"),
                "attempt {attempt} must fail via the statement bound, got: {err:?}"
            );
            assert!(
                started.elapsed() >= bound,
                "attempt {attempt} failed before the bound elapsed: {:?}",
                started.elapsed()
            );
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "attempt {attempt} took too long: {:?}",
                started.elapsed()
            );
            assert_eq!(
                connections.load(Ordering::SeqCst),
                attempt as usize,
                "each attempt must open a fresh physical connection (permit released by detach)"
            );
        }
    }

    /// The read of the column types has the same bound: against a peer that
    /// stopped responding it fails retriable at the timeout and discards the
    /// connection, so a sink that reads the table never hangs there.
    #[tokio::test]
    async fn test_column_type_read_times_out_and_discards_dead_connection() {
        let bound = Duration::from_millis(300);
        let (addr, connections) = spawn_silent_postgres().await;
        let url = format!(
            "postgres://user@{}:{}/db?sslmode=disable",
            addr.ip(),
            addr.port()
        );
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy(&url)
            .expect("lazy pool");

        for attempt in 1..=3usize {
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                table_column_types(&pool, "public", "t", &["id".to_string()], bound),
            )
            .await
            .unwrap_or_else(|_| panic!("attempt {attempt} must not hang on a silent server"));
            let err = result.expect_err("must time out against a silent server");
            assert!(err.is_retriable(), "{err:?}");
            assert!(
                format!("{err:?}").contains("were not read within"),
                "{err:?}"
            );
            assert_eq!(connections.load(Ordering::SeqCst), attempt);
        }
    }

    // ------- postgres_type_to_arrow_type / _to_arrow_field routing -------
    //
    // Regression guard: prior to this fix, `NUMERIC(p, s)` with
    // `p > 38` would return `Decimal128(p, s)` which violates Arrow's max
    // Decimal128 precision (38). The fix routes by precision band:
    //   p ≤ 38 → Decimal128, 38 < p ≤ 76 → Decimal256, p > 76 → decimal_arb.

    #[test]
    fn numeric_within_decimal128_precision_routes_to_decimal128() {
        let dt = postgres_type_to_arrow_type("NUMERIC(20, 5)").unwrap();
        assert_eq!(dt, DataType::Decimal128(20, 5));
    }

    #[test]
    fn numeric_above_decimal128_routes_to_decimal256_when_within_76() {
        // `NUMERIC(50, 10)` previously produced an invalid
        // Decimal128(50, 10); now it routes to Decimal256.
        let dt = postgres_type_to_arrow_type("NUMERIC(50, 10)").unwrap();
        assert_eq!(dt, DataType::Decimal256(50, 10));
    }

    #[test]
    fn numeric_at_decimal256_boundary_routes_to_decimal256() {
        let dt = postgres_type_to_arrow_type("NUMERIC(76, 38)").unwrap();
        assert_eq!(dt, DataType::Decimal256(76, 38));
    }

    #[test]
    fn numeric_exceeding_decimal256_routes_to_decimal_arb_storage() {
        // `NUMERIC(100, 18)` previously produced an invalid
        // Decimal128(100, 18); now it routes to the decimal_arb storage type.
        let dt = postgres_type_to_arrow_type("NUMERIC(100, 18)").unwrap();
        assert_eq!(dt, DataType::LargeBinary);
    }

    #[test]
    fn arrow_field_for_wide_numeric_carries_decimal_arb_metadata() {
        let field = postgres_type_to_arrow_field("NUMERIC(100, 18)", "amount", true).unwrap();
        assert!(
            DecimalArbType::is_decimal_arb_field(&field),
            "wide-precision NUMERIC must produce a decimal_arb field"
        );
        assert_eq!(
            DecimalArbType::precision_scale_from_field(&field),
            Some((100, 18))
        );
        assert!(field.is_nullable());
    }

    #[test]
    fn arrow_field_for_narrow_numeric_omits_decimal_arb_metadata() {
        let field = postgres_type_to_arrow_field("NUMERIC(20, 5)", "amount", false).unwrap();
        assert!(!DecimalArbType::is_decimal_arb_field(&field));
        assert_eq!(field.data_type(), &DataType::Decimal128(20, 5));
    }

    #[test]
    fn arrow_field_for_wide_numeric_rejects_negative_scale() {
        // decimal_arb invariant: scale >= 0; reject negative-scale Postgres types
        // rather than silently dropping the constraint.
        let result = postgres_type_to_arrow_field("NUMERIC(100, -2)", "x", false);
        assert!(result.is_err());
    }

    #[test]
    fn numeric_without_params_keeps_default_routing() {
        // Bare `NUMERIC` defaults to Decimal128(38, 9) per the existing
        // contract; this test pins the behavior so the wide-precision fix
        // doesn't accidentally change it.
        let dt = postgres_type_to_arrow_type("NUMERIC").unwrap();
        assert_eq!(dt, DataType::Decimal128(38, 9));
    }
}
