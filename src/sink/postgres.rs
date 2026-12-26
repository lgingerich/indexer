//! `PostgreSQL` 18 storage: the shared [`SqlStore`] over a `tokio-postgres` client.
//!
//! Tables live in a schema named for the chain unless `schema` names another, so chains
//! sharing a database keep their tables apart. A flush stages each table with binary `COPY`, which sends every value in
//! `PostgreSQL`'s native field format so the server parses no text, then merges it on
//! `(chain, dedupe_key)`, the primary key — the replica identity logical replication needs
//! to publish a delete. Unsigned 64-bit integers are `NUMERIC(20,0)`, since `PostgreSQL`
//! has no unsigned bigint, and wider integers `NUMERIC(78,0)`, exact to 256 bits.
//! Connection strings accept the driver's URL or keyword syntax; TLS uses platform
//! certificate validation and the connection's `sslmode`.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::U256;
use bytes::{Buf as _, BufMut, BytesMut};
use futures_util::pin_mut;
use postgres_native_tls::MakeTlsConnector;
use serde::Deserialize;
use tokio_postgres::Client;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::{FromSql, IsNull, Kind, ToSql, Type, to_sql_checked};

use crate::metrics;
use crate::secret::Secret;
use crate::sink::channel::Batching;
use crate::sink::route::{StoreBackend, Tables};
use crate::sink::sql::{self, Dialect, ident};
use crate::sink::store::{Engine, SqlStore};
use crate::sink::store_error::{EngineError, Operation, StoreError};
use crate::sink::table::{ColumnType, Row, Schema, Table, TableDef, TableId, Value};
use crate::window::UndoWindow;

/// `PostgreSQL` connection and backlog batching settings for `[sink.postgres]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresSettings {
    /// The tables this store writes. Required.
    pub tables: Tables,
    /// The chain's undo window, from `[ingest] undo_window`.
    #[serde(skip)]
    pub undo_window: UndoWindow,
    /// `PostgreSQL` URL or keyword connection string. Required; a [`Secret`], since it
    /// carries the password, so a deployment names it as `{ env = "NAME" }`.
    pub connection_string: Secret,
    /// The database schema the tables live in, and the one the single-writer lock is
    /// taken on. Defaults to the chain's name.
    #[serde(default)]
    pub schema: Option<String>,
    /// Maximum records folded from queued blocks into one commit; blocks are never split.
    #[serde(default = "default_batch_records")]
    pub batch_records: usize,
    /// How long, in milliseconds, a block at the tip may wait for its commit so the blocks
    /// after it share that commit. Zero, the default, commits each block as it arrives.
    #[serde(default)]
    pub commit_wait_ms: u64,
}

impl PostgresSettings {
    /// The database schema the tables of `chain` live in: [`schema`](Self::schema), or
    /// the chain's name.
    #[must_use]
    pub fn schema_for<'a>(&'a self, chain: &'a str) -> &'a str {
        self.schema.as_deref().unwrap_or(chain)
    }

    /// When the store commits: up to [`batch_records`](Self::batch_records) records, as
    /// soon as they are gathered or once the oldest block has waited
    /// [`commit_wait_ms`](Self::commit_wait_ms).
    pub(crate) const fn batching(&self) -> Batching {
        Batching {
            wait: Duration::from_millis(self.commit_wait_ms),
            blocks: self.undo_window.flush_blocks(),
            ..Batching::eager(self.batch_records)
        }
    }
}

/// Twenty thousand: a backlog then commits in batches that take about half a second,
/// where each commit's fixed cost — an fsync, a staging table per table, a dozen round
/// trips — no longer dominates. At the tip it changes nothing: a block commits as soon
/// as it arrives, alone.
const fn default_batch_records() -> usize {
    20_000
}

/// Session settings applied on open: server-side TCP keepalives, and a statement
/// timeout well above a commit's half second. Startup's table and index creation runs
/// without it (see [`Dialect::UNTIMED`]), since an index build has no such bound.
const SESSION_SETTINGS: &str = "SET tcp_keepalives_idle = 30; \
     SET tcp_keepalives_interval = 10; \
     SET tcp_keepalives_count = 3; \
     SET statement_timeout = '5min'";

/// A store in `PostgreSQL`.
pub type PostgresSink = SqlStore<Postgres>;

/// How long a store keeps trying to connect again once the server closes the
/// connection: longer than the server's keepalives take to end a session whose client
/// vanished and so release the writer lock it held (see [`SESSION_SETTINGS`]). Then the
/// error stands and the process stops, as it would have.
const RECONNECT_FOR: Duration = Duration::from_mins(2);

/// The first wait between attempts to connect again, doubled after each failed one up to
/// [`MAX_RECONNECT_DELAY`].
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// The longest wait between attempts to connect again.
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(15);

/// How long a failed statement waits for its connection to end before the failure is
/// taken for one of the statement's own. The driver fails the statement as the
/// connection breaks, a moment before the connection's task ends.
const CLOSE_WAIT: Duration = Duration::from_secs(1);

/// A connected client, and the task driving its connection.
#[derive(Debug)]
pub struct Postgres {
    client: Client,
    connection_task: tokio::task::JoinHandle<()>,
    /// How to connect again when the server closes the connection. Boxed: the parsed
    /// settings are most of the store's size, and read only on a reconnect.
    reconnect: Box<Reconnect>,
    /// Cached `COPY ... FROM STDIN` statement and column types per table, built once.
    copy_plans: HashMap<TableId, (String, Vec<Type>)>,
}

/// What connecting again needs: the parsed connection settings, the database schema the
/// store writes, and whether it holds that schema's writer lock.
#[derive(Debug)]
struct Reconnect {
    config: tokio_postgres::Config,
    namespace: String,
    writer: Writer,
}

impl Drop for Postgres {
    fn drop(&mut self) {
        self.connection_task.abort();
    }
}

/// Whether a store is its database schema's writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Writer {
    /// The running indexer's store, the one writer: it takes the schema's single-writer
    /// lock, which a second indexer would contend for.
    Sole,
    /// A backfill beside the running store: it only upserts decoded rows below a bound
    /// the running store never deletes at, and no ledger, so it takes no lock.
    Beside,
}

impl PostgresSink {
    /// Connects using platform TLS, takes the single-writer lock on the database schema
    /// the settings name for `chain` (see [`PostgresSettings::schema_for`]) when `writer`
    /// is [`Writer::Sole`], and creates its tables there before anything is written.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Engine`] when TLS, the connection, or table creation fails,
    /// and [`StoreError::Locked`] when another process holds the lock.
    pub async fn open(
        settings: &PostgresSettings,
        schema: Arc<Schema>,
        chain: &str,
        writer: Writer,
    ) -> Result<Self, StoreError> {
        let mut config: tokio_postgres::Config = settings
            .connection_string
            .expose()
            .parse()
            .map_err(opening)?;
        // Probe an idle connection after 30 seconds, every 10, and drop it after 3
        // misses, so a dead server fails this connection in about a minute, not two hours.
        config
            .keepalives_idle(Duration::from_secs(30))
            .keepalives_interval(Duration::from_secs(10))
            .keepalives_retries(3);
        let namespace = settings.schema_for(chain);
        let (client, task) = connect_as_writer(&config, namespace, writer).await?;
        let engine = Postgres {
            client,
            connection_task: task,
            reconnect: Box::new(Reconnect {
                config,
                namespace: namespace.to_owned(),
                writer,
            }),
            copy_plans: HashMap::new(),
        };
        let store = Self::new(engine, schema, chain, namespace, settings.undo_window).await?;
        tracing::info!("PostgreSQL storage opened");
        Ok(store)
    }
}

/// Connects with `config` and, as [`Writer::Sole`], takes the writer lock on the
/// database schema `namespace`, returning the client and the task driving its
/// connection. The lock is the session's, so every new session takes it here, before it
/// can write.
///
/// The connection uses platform TLS and [`SESSION_SETTINGS`].
///
/// # Errors
///
/// Returns [`StoreError::Engine`] when TLS, the connection, or a setting fails, and
/// [`StoreError::Locked`] when another session holds the lock.
async fn connect_as_writer(
    config: &tokio_postgres::Config,
    namespace: &str,
    writer: Writer,
) -> Result<(Client, tokio::task::JoinHandle<()>), StoreError> {
    let connector = MakeTlsConnector::new(
        native_tls::TlsConnector::new().map_err(StoreError::engine(Operation::Open, None))?,
    );
    let (client, connection) = config.connect(connector).await.map_err(opening)?;
    let task = tokio::spawn(async move {
        if let Err(error) = connection.await {
            // The driver shows a server's error as `db error` alone; what the server said,
            // such as a FATAL `57P01` for a shutdown, is in its fields.
            if let Some(db) = error.as_db_error() {
                tracing::error!(
                    code = db.code().code(),
                    severity = db.severity(),
                    message = db.message(),
                    "PostgreSQL connection stopped"
                );
            } else {
                tracing::error!(error = %PgError(error), "PostgreSQL connection stopped");
            }
        }
    });
    // The same probes from the server's side, so a session whose process was killed
    // ends within a minute and releases the writer lock below. A statement stuck
    // behind such a session's locks fails after five minutes rather than hanging.
    if let Err(error) = client.batch_execute(SESSION_SETTINGS).await {
        task.abort();
        return Err(opening(error));
    }
    if writer == Writer::Beside {
        return Ok((client, task));
    }
    // One writer per database schema, held for the life of this connection.
    let locked: Result<bool, _> = client
        .query_one(
            "SELECT pg_try_advisory_lock(hashtext('indexer'), hashtext($1))",
            &[&namespace],
        )
        .await
        .and_then(|row| row.try_get(0));
    match locked {
        Ok(true) => Ok((client, task)),
        Ok(false) => {
            task.abort();
            Err(StoreError::Locked {
                schema: namespace.to_owned(),
            })
        }
        Err(error) => {
            task.abort();
            Err(opening(error))
        }
    }
}

impl Postgres {
    /// Connects again with `reconnect`, takes the writer lock again if it held it, and
    /// makes the store's database schema the session's default, as opening the store did.
    /// The tables are already there.
    async fn reconnect(&mut self) -> Result<(), StoreError> {
        let Reconnect {
            config,
            namespace,
            writer,
        } = &*self.reconnect;
        let (client, task) = connect_as_writer(config, namespace, *writer).await?;
        if let Err(error) = client.batch_execute(&Self::use_schema(namespace)).await {
            task.abort();
            return Err(opening(error));
        }
        self.client = client;
        std::mem::replace(&mut self.connection_task, task).abort();
        Ok(())
    }

    /// Whether the connection ended, waiting up to [`CLOSE_WAIT`] for it to.
    async fn closed(&self) -> bool {
        let deadline = tokio::time::Instant::now() + CLOSE_WAIT;
        while !self.client.is_closed() {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }
}

/// A `tokio-postgres` error, shown with its cause. The driver's own `Display` names only
/// the kind — `db error`, `error communicating with the server` — and leaves what the
/// server said, or the I/O error, to its source.
#[derive(Debug)]
struct PgError(tokio_postgres::Error);

impl std::fmt::Display for PgError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)?;
        if let Some(db) = self.0.as_db_error() {
            write!(
                f,
                ": {} {}: {}",
                db.severity(),
                db.code().code(),
                db.message()
            )
        } else if let Some(source) = self.0.source() {
            write!(f, ": {source}")
        } else {
            Ok(())
        }
    }
}

// No `source`: `Display` already shows it, and a caller printing the chain would show it
// twice.
impl Error for PgError {}

/// A driver error while opening the store or connecting again.
fn opening(error: tokio_postgres::Error) -> StoreError {
    StoreError::engine(Operation::Open, None)(pg(error))
}

/// A driver error as an engine error that shows its cause.
fn pg(error: tokio_postgres::Error) -> EngineError {
    Box::new(PgError(error))
}

impl Dialect for Postgres {
    const INDEXES: bool = true;
    const UNTIMED: Option<&'static str> = Some("SET LOCAL statement_timeout = 0");
    const DESCRIBE: &'static str = "SELECT c.relname::TEXT, a.attname::TEXT, \
         format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
         JOIN pg_class c ON c.oid = a.attrelid \
         WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema()) \
         AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY c.relname, a.attnum";

    fn any_of(column: &str, param: &str) -> String {
        format!("{column} = ANY({param})")
    }

    fn type_name(kind: ColumnType) -> String {
        match kind {
            ColumnType::Uint => "NUMERIC(20,0)",
            ColumnType::Int => "BIGINT",
            ColumnType::BigInt => "NUMERIC(78,0)",
            ColumnType::Text => "TEXT",
            ColumnType::Bool => "BOOLEAN",
            ColumnType::Timestamp => "TIMESTAMP",
            ColumnType::Document => "JSONB",
            ColumnType::List(element) => return format!("{}[]", Self::type_name(*element)),
        }
        .to_owned()
    }

    /// The type name, which the startup check compares without case, except that the
    /// server spells `TIMESTAMP` out in full.
    fn reported_type(kind: ColumnType) -> String {
        match kind {
            ColumnType::Timestamp => "timestamp without time zone".to_owned(),
            ColumnType::List(element) => format!("{}[]", Self::reported_type(*element)),
            other => Self::type_name(other),
        }
    }

    fn use_schema(schema: &str) -> String {
        format!("SET search_path TO {}", ident(schema))
    }

    /// A temp table emptied by a `DELETE` after its merge, not `ON COMMIT DELETE ROWS`: a
    /// commit that touched any temp table truncates every such table in the session,
    /// rebuilding each one's toast index and dropping its cached catalog entry, which the
    /// next use reads back from `pg_class`, `pg_attribute`, and `pg_index`.
    fn create_staging(table: &TableDef, staging: &str) -> String {
        format!(
            "CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS)",
            ident(staging),
            ident(&table.name)
        )
    }

    /// Autovacuum never visits a temp table, so the session reclaims what its deletes left.
    fn vacuum_staging(staging: &[&str]) -> Option<String> {
        let tables = staging.iter().map(|name| ident(name)).collect::<Vec<_>>();
        Some(format!("VACUUM {}", tables.join(", ")))
    }

    fn create_partitioned(table: &TableDef) -> bool {
        daily_partition_retention(&table.name).is_some()
    }

    /// `accepted_blocks` is a rolling window: every block inserts a row and a prune deletes
    /// the oldest (`UndoWindow::prune_every`), so a table of a few thousand rows sees
    /// millions of changes. By Postgres's
    /// defaults (50 changes plus a share of the rows) that is a vacuum every minute or two
    /// and an analyze more often still, on a fast chain. Vacuum after 20k dead or new rows,
    /// a few megabytes left to reuse, and re-analyze after 100k changes: its lookups go by
    /// key, and the planner reads the index's own end for heights past the statistics.
    ///
    /// High-churn tables in `DAILY_PARTITIONED_TABLES` are registered with `pg_partman`
    /// when the `partman` schema is installed (and not already registered), or given a
    /// `_default` partition when `partman` is absent so inserts work on plain `PostgreSQL`.
    fn tune_table(table: &TableDef) -> Option<String> {
        if table.name == Table::AcceptedBlock.name() {
            return Some(format!(
                "ALTER TABLE {} SET (autovacuum_vacuum_threshold = 20000, \
                 autovacuum_vacuum_insert_threshold = 20000, \
                 autovacuum_analyze_threshold = 100000)",
                ident(&table.name)
            ));
        }
        let retention = daily_partition_retention(&table.name)?;
        Some(register_daily_partitioned(&table.name, retention))
    }
}

/// High-churn tables created as daily `block_timestamp` range-partitioned tables
/// (`PRIMARY KEY (chain, dedupe_key, block_timestamp)`) and registered with `pg_partman`
/// when its `partman` schema is installed, paired with their retention interval.
const DAILY_PARTITIONED_TABLES: [(&str, &str); 4] = [
    ("metric_v1_oracle_prices", "4 days"),
    ("metric_v1_compressed_oracle_prices", "3 days"),
    ("uniswap_v3_pool_swap", "2 days"),
    ("uniswap_v4_pool_manager_swap", "2 days"),
];

/// Retention interval for `table` if it is one of [`DAILY_PARTITIONED_TABLES`].
fn daily_partition_retention(table: &str) -> Option<&'static str> {
    DAILY_PARTITIONED_TABLES
        .iter()
        .find_map(|&(name, retention)| (name == table).then_some(retention))
}

/// Idempotent `DO` block that registers a newly created daily-partitioned `table` with
/// `pg_partman` (using `retention`, `premake = 3`, `retention_keep_table = false`, and
/// `infinite_time_partitions = true`) when the `partman` schema is present, or creates a
/// `_default` partition when `partman` is absent (or inaccessible on a fresh table) so
/// writes succeed without manual partition setup. Existing unpartitioned tables
/// (`relkind <> 'p'`) and tables already in `partman.part_config` are left untouched.
fn register_daily_partitioned(table: &str, retention: &str) -> String {
    format!(
        "DO $$\n\
         DECLARE\n\
             v_schema TEXT := current_schema();\n\
             v_parent TEXT := format('%I.%I', v_schema, '{table}');\n\
             v_oid OID := to_regclass(v_parent);\n\
         BEGIN\n\
             IF v_oid IS NULL OR (SELECT relkind FROM pg_catalog.pg_class WHERE oid = v_oid) <> 'p' THEN\n\
                 RETURN;\n\
             END IF;\n\
             IF to_regnamespace('partman') IS NOT NULL THEN\n\
                 BEGIN\n\
                     IF NOT EXISTS (\n\
                         SELECT 1 FROM partman.part_config WHERE parent_table = v_parent\n\
                     ) THEN\n\
                         PERFORM partman.create_parent(\n\
                             p_parent_table := v_parent,\n\
                             p_control := 'block_timestamp',\n\
                             p_interval := '1 day',\n\
                             p_premake := 3\n\
                         );\n\
                         UPDATE partman.part_config\n\
                         SET retention = '{retention}',\n\
                             retention_keep_table = false,\n\
                             infinite_time_partitions = true\n\
                         WHERE parent_table = v_parent;\n\
                     END IF;\n\
                     RETURN;\n\
                 EXCEPTION WHEN insufficient_privilege THEN\n\
                     RAISE WARNING 'pg_partman registration skipped for %: insufficient privilege', v_parent;\n\
                 END;\n\
             END IF;\n\
             IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits WHERE inhparent = v_oid) THEN\n\
                 EXECUTE format(\n\
                     'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %I.%I DEFAULT',\n\
                     v_schema,\n\
                     '{table}_default',\n\
                     v_schema,\n\
                     '{table}'\n\
                 );\n\
             END IF;\n\
         END\n\
         $$"
    )
}

/// The wire type a column of `kind` is copied as.
///
/// # Errors
///
/// Fails for a list of lists, which [`ColumnType::list`] never builds and no
/// one-dimensional array holds, rather than copying it as some other type.
fn pg_type(kind: ColumnType) -> Result<Type, EngineError> {
    Ok(match kind {
        ColumnType::Uint | ColumnType::BigInt => Type::NUMERIC,
        ColumnType::Int => Type::INT8,
        ColumnType::Text => Type::TEXT,
        ColumnType::Bool => Type::BOOL,
        ColumnType::Timestamp => Type::TIMESTAMP,
        ColumnType::Document => Type::JSONB,
        // A list's element is a scalar (see `ColumnType::list`), so this is one dimension.
        ColumnType::List(element) => match *element {
            ColumnType::Uint | ColumnType::BigInt => Type::NUMERIC_ARRAY,
            ColumnType::Int => Type::INT8_ARRAY,
            ColumnType::Text => Type::TEXT_ARRAY,
            ColumnType::Bool => Type::BOOL_ARRAY,
            ColumnType::Timestamp => Type::TIMESTAMP_ARRAY,
            ColumnType::Document => Type::JSONB_ARRAY,
            ColumnType::List(_) => return Err(format!("cannot copy a {kind:?} column").into()),
        },
    })
}

/// Parameters as the driver takes them.
fn to_sql(values: &[Value]) -> Vec<&(dyn ToSql + Sync)> {
    values
        .iter()
        .map(|value| -> &(dyn ToSql + Sync) { value })
        .collect()
}

impl Engine for Postgres {
    type Dialect = Self;

    async fn partitioned_tables(&mut self) -> Result<HashSet<String>, EngineError> {
        let rows = self
            .client
            .query(
                "SELECT c.relname FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema() AND c.relkind = 'p'",
                &[],
            )
            .await
            .map_err(pg)?;
        Ok(rows
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .collect())
    }

    async fn execute(&mut self, sql: &str, params: &[Value]) -> Result<(), EngineError> {
        if params.is_empty() {
            self.client.batch_execute(sql).await.map_err(pg)?;
        } else {
            self.client
                .execute(sql, &to_sql(params))
                .await
                .map_err(pg)?;
        }
        Ok(())
    }

    async fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, EngineError> {
        let rows = self.client.query(sql, &to_sql(params)).await.map_err(pg)?;
        rows.iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| row.try_get(index).map_err(pg))
                    .collect()
            })
            .collect()
    }

    async fn load(
        &mut self,
        table: &TableDef,
        staging: &str,
        rows: &[&Row],
    ) -> Result<(), EngineError> {
        let (statement, types) = match self.copy_plans.entry(table.id) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let statement = format!(
                    "COPY {} ({}) FROM STDIN WITH (FORMAT binary)",
                    ident(staging),
                    sql::column_list(table)
                );
                let types: Vec<Type> = table
                    .columns
                    .iter()
                    .map(|column| pg_type(column.kind))
                    .collect::<Result<_, _>>()?;
                slot.insert((statement, types))
            }
        };
        let sink = self.client.copy_in(statement.as_str()).await.map_err(pg)?;
        let writer = BinaryCopyInWriter::new(sink, types);
        pin_mut!(writer);
        for row in rows {
            writer.as_mut().write_raw(row.values()).await.map_err(pg)?;
        }
        writer.as_mut().finish().await.map_err(pg)?;
        Ok(())
    }

    /// When the server closed the connection — a restart, a failover, an operator ending
    /// the session — connects again, retrying for about two minutes (see
    /// `RECONNECT_FOR`). The failed transaction ended with the session, so the store
    /// is as its last commit left it, and the batch it kept can be written again.
    async fn recover(&mut self) -> Result<bool, StoreError> {
        if !self.closed().await {
            return Ok(false);
        }
        tracing::warn!("PostgreSQL connection lost; connecting again");
        let deadline = tokio::time::Instant::now() + RECONNECT_FOR;
        let mut delay = RECONNECT_DELAY;
        loop {
            match self.reconnect().await {
                Ok(()) => {
                    metrics::store_reconnected(StoreBackend::Postgres.name());
                    tracing::info!("PostgreSQL connection restored; retrying the commit");
                    return Ok(true);
                }
                Err(error) => {
                    if tokio::time::Instant::now() + delay > deadline {
                        return Err(error);
                    }
                    tracing::warn!(%error, retry_in_ms = delay.as_millis(),
                        "PostgreSQL could not connect again");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(MAX_RECONNECT_DELAY);
                }
            }
        }
    }
}

/// Seconds from the Unix epoch to `PostgreSQL`'s, 2000-01-01.
const POSTGRES_EPOCH_SECONDS: i64 = 946_684_800;

/// `NUMERIC` binary layout: a sign and base-10_000 digits, most significant first.
///
/// A `uint256` needs at most twenty digits. Zero is the empty digit list `PostgreSQL`
/// expects.
fn write_numeric(negative: bool, magnitude: U256, out: &mut BytesMut) {
    let base = U256::from(10_000_u16);
    let mut digits = [0_i16; 20];
    let mut len = 0_usize;
    let mut value = magnitude;
    while !value.is_zero() {
        let (quotient, remainder) = value.div_rem(base);
        // `remainder < 10_000`, which always fits in `i16`.
        digits[len] = remainder.to::<u16>().cast_signed();
        len += 1;
        value = quotient;
    }
    write_numeric_digits(negative, &digits[..len], out);
}

/// Fast path of [`write_numeric`] for a 64-bit unsigned integer (at most 5 base-10_000
/// digits, avoiding 256-bit division).
fn write_numeric_u64(mut value: u64, out: &mut BytesMut) {
    let mut digits = [0_i16; 5];
    let mut len = 0_usize;
    while value != 0 {
        digits[len] = (value % 10_000) as i16;
        len += 1;
        value /= 10_000;
    }
    write_numeric_digits(false, &digits[..len], out);
}

/// Writes the binary header and big-endian base-10_000 `digits` (stored least-significant
/// first) into `out`.
fn write_numeric_digits(negative: bool, digits: &[i16], out: &mut BytesMut) {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "at most 20 base-10_000 digits"
    )]
    let count = digits.len() as i16;
    out.put_i16(count);
    out.put_i16((count - 1).max(0));
    out.put_i16(if negative && count > 0 { 0x4000 } else { 0 });
    out.put_i16(0);
    for digit in digits.iter().rev() {
        out.put_i16(*digit);
    }
}

/// Reads an integral `NUMERIC`, the inverse of [`write_numeric`].
fn read_numeric(mut raw: &[u8]) -> Result<Value, Box<dyn Error + Sync + Send>> {
    if raw.len() < 8 {
        return Err("short NUMERIC".into());
    }
    let count = raw.get_i16();
    let weight = raw.get_i16();
    let sign = raw.get_u16();
    let _scale = raw.get_i16();
    if sign == 0xC000 {
        return Err("NUMERIC is NaN".into());
    }
    let base = U256::from(10_000_u16);
    let mut magnitude = U256::ZERO;
    for _ in 0..count {
        if raw.len() < 2 {
            return Err("short NUMERIC digits".into());
        }
        magnitude = magnitude * base + U256::from(u16::try_from(raw.get_i16())?);
    }
    // Trailing zero groups are omitted: the value is the digits times 10_000^(weight + 1
    // - count).
    for _ in 0..(i32::from(weight) + 1 - i32::from(count)).max(0) {
        magnitude *= base;
    }
    Ok(Value::BigInt {
        negative: sign == 0x4000,
        magnitude,
    })
}

/// One-dimensional array binary layout: dimensions, a null flag, the element type, the
/// length and lower bound, then each element as a length and its own binary form. An empty
/// array has no dimensions.
fn write_array(
    values: &[Value],
    element: &Type,
    out: &mut BytesMut,
) -> Result<(), Box<dyn Error + Sync + Send>> {
    out.put_i32(i32::from(!values.is_empty()));
    out.put_i32(i32::from(values.contains(&Value::Null)));
    out.put_u32(element.oid());
    if !values.is_empty() {
        out.put_i32(i32::try_from(values.len())?);
        out.put_i32(1);
    }
    for value in values {
        let start = out.len();
        out.put_i32(0);
        let length = match value.to_sql(element, out)? {
            IsNull::Yes => -1,
            IsNull::No => i32::try_from(out.len() - start - 4)?,
        };
        out[start..start + 4].copy_from_slice(&length.to_be_bytes());
    }
    Ok(())
}

impl ToSql for Value {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match (self, ty) {
            (Self::Null, _) => return Ok(IsNull::Yes),
            (Self::Uint(number), &Type::NUMERIC) => {
                write_numeric_u64(*number, out);
            }
            (
                Self::BigInt {
                    negative,
                    magnitude,
                },
                &Type::NUMERIC,
            ) => write_numeric(*negative, *magnitude, out),
            (Self::Int(number), &Type::INT8) => out.put_i64(*number),
            (Self::Text(text), &Type::TEXT) => out.extend_from_slice(text.as_bytes()),
            (Self::Bool(flag), &Type::BOOL) => out.put_u8(u8::from(*flag)),
            (Self::Timestamp(seconds), &Type::TIMESTAMP) => {
                let micros = (i64::try_from(*seconds)? - POSTGRES_EPOCH_SECONDS)
                    .checked_mul(1_000_000)
                    .ok_or("timestamp out of range")?;
                out.put_i64(micros);
            }
            (Self::Document(json), &Type::JSONB) => {
                out.put_u8(1);
                out.extend_from_slice(json.as_bytes());
            }
            (Self::List(values), ty) => match ty.kind() {
                Kind::Array(element) => write_array(values, element, out)?,
                _ => return Err(format!("cannot encode {self:?} as {ty}").into()),
            },
            _ => return Err(format!("cannot encode {self:?} as {ty}").into()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        match ty.kind() {
            Kind::Array(element) => <Self as ToSql>::accepts(element),
            _ => matches!(
                *ty,
                Type::NUMERIC
                    | Type::INT8
                    | Type::TEXT
                    | Type::BOOL
                    | Type::TIMESTAMP
                    | Type::JSONB
            ),
        }
    }

    to_sql_checked!();
}

/// What a startup read returns: the scalar columns the stores read back.
impl<'a> FromSql<'a> for Value {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(match *ty {
            Type::NUMERIC => read_numeric(raw)?,
            Type::INT8 => Self::Int(i64::from_sql(ty, raw)?),
            Type::TEXT | Type::VARCHAR => Self::Text(String::from_sql(ty, raw)?),
            Type::BOOL => Self::Bool(bool::from_sql(ty, raw)?),
            // A version byte, 1, then the document's text.
            Type::JSONB => match raw.split_first() {
                Some((1, text)) => Self::Document(std::str::from_utf8(text)?.to_owned()),
                _ => return Err("an unknown JSONB encoding".into()),
            },
            Type::TIMESTAMP => {
                let seconds =
                    i64::from_sql(&Type::INT8, raw)?.div_euclid(1_000_000) + POSTGRES_EPOCH_SECONDS;
                Self::Timestamp(u64::try_from(seconds)?)
            }
            _ => return Err(format!("cannot read {ty} as a value").into()),
        })
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self::Null)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::NUMERIC
                | Type::INT8
                | Type::TEXT
                | Type::VARCHAR
                | Type::BOOL
                | Type::JSONB
                | Type::TIMESTAMP
        )
    }
}

#[cfg(test)]
mod tests;
