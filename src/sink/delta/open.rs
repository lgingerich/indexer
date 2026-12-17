//! Opening the lake: its tables, the object store they share, the checks an existing
//! table must pass before the run writes to it, and the repair that follows.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use deltalake::logstore::object_store::path::Path as ObjectPath;
use deltalake::logstore::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as ObjectResult,
};
use deltalake::logstore::{ObjectStoreRef, store_for};
use deltalake::{
    DeltaTable, DeltaTableBuilder, DeltaTableError, ObjectStoreError, ensure_table_uri,
};
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use tracing::{info, warn};

use super::arrow::{self, PARTITION};
use super::lake::{CONCURRENT_CHECKPOINTS, Lake, commit_properties, zstd_writer};
use super::{COMMIT_DEADLINE, CONCURRENT_TABLES, DeltaSettings, DeltaSink, Phase, maintenance};
use crate::secret::Secret;
use crate::sink::batch::Batch;
use crate::sink::store_error::{self, ColumnDrift, Operation, StoreError};
use crate::sink::table::{
    CONTRACT_COLUMNS, ColumnType, LEDGER_COLUMNS, REORG_COLUMNS, Schema, Table, TableDef,
    TableError, TableId,
};
use crate::sink::{Restored, hex, millis};
use crate::wire::envelope::ChainId;

impl DeltaSink {
    /// Opens every table of `schema` under `<uri>/<chain>/`, creating the ones that do
    /// not exist, and repairs what a stopped commit left behind.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Engine`] when a table cannot be opened, created, read, or
    /// repaired, [`StoreError::Reserved`] when a table declares the partition column,
    /// [`StoreError::Drift`] when an existing table does not match its definition,
    /// [`StoreError::Table`] when a startup read names a column its table lacks, and
    /// [`StoreError::Restore`] when the ledger holds a value that does not parse.
    pub async fn open(
        settings: &DeltaSettings,
        schema: Arc<Schema>,
        chain: &str,
    ) -> Result<Self, StoreError> {
        for (table, columns) in [
            (Table::Contract, &CONTRACT_COLUMNS[..]),
            (Table::AcceptedBlock, &LEDGER_COLUMNS[..]),
            (Table::Reorg, &REORG_COLUMNS[..]),
        ] {
            require(schema.dataset(table), columns)?;
        }
        let started = Instant::now();
        let root = settings.uri.trim_end_matches('/');
        let storage = Storage::new(root, &settings.storage)?;
        let checkpoints = Arc::new(Semaphore::new(CONCURRENT_CHECKPOINTS));
        // Each open is a few requests that wait on the store, and a run has a table per
        // event, so they overlap: one after another, a hundred tables took minutes.
        // Boxed, as is the repair's scan: the compiler cannot otherwise prove the open
        // `Send` through these closures' borrowed arguments, which running it on the
        // store's own runtime needs (rust-lang/rust#102211).
        let mut lakes: Vec<Lake> = stream::iter(schema.tables())
            .map(|def| {
                let uri = format!("{root}/{chain}/{}", def.name);
                let missing = Missing::Create {
                    width: settings.partition_blocks,
                };
                open_table(&storage, uri, def, missing, Arc::clone(&checkpoints))
            })
            .boxed()
            .buffered(CONCURRENT_TABLES)
            .try_collect()
            .await?;
        for lake in &mut lakes {
            lake.checkpoint_if_due();
        }
        let opened = started.elapsed();
        let positions = lakes
            .iter()
            .enumerate()
            .map(|(position, lake)| (lake.def.id, position))
            .collect();
        let mut sink = Self {
            lakes,
            positions,
            batch: Batch::new(Arc::clone(&schema), ChainId::new(chain)),
            schema,
            committed: HashMap::new(),
            window: settings.undo_window,
            writer: zstd_writer(),
            published_tip: Arc::new(AtomicU64::new(0)),
            maintenance: None,
            phase: Phase::Ready,
            appending: None,
            deadline: COMMIT_DEADLINE,
            #[cfg(test)]
            stop_before: None,
        };
        let read = Instant::now();
        let ledger = sink
            .lake(Table::AcceptedBlock)
            .read_ledger(settings.undo_window)
            .await?;
        let read = read.elapsed();
        let repaired = Instant::now();
        let contracts = sink.repair(&ledger).await?;
        let repaired = repaired.elapsed();
        sink.committed = ledger
            .iter()
            .map(|block| (hex(&block.hash), block.height))
            .collect();
        // After the repair, which deletes a stopped commit's handoffs with its other rows.
        let handoffs = sink.handoffs().await?;
        sink.phase = Phase::Opened(Restored {
            contracts,
            handoffs,
            ledger,
        });
        sink.publish_tip();
        if settings.maintenance {
            // Started after the repair, so it never compacts what the repair deletes.
            let tables = sink
                .lakes
                .iter()
                .filter(|lake| arrow::partitioned(&lake.def).is_some())
                .map(maintenance::Target::for_lake)
                .collect();
            let retention = Duration::from_hours(settings.vacuum_retention_hours.max(1));
            sink.maintenance = Some(maintenance::spawn(
                tables,
                Arc::clone(&sink.published_tip),
                settings.undo_window,
                retention,
                sink.writer.clone(),
            ));
        }
        info!(
            %chain,
            uri = root,
            tables = sink.lakes.len(),
            tip = ?sink.tip(),
            open_ms = millis(opened),
            ledger_ms = millis(read),
            repair_ms = millis(repaired),
            elapsed_ms = millis(started.elapsed()),
            "delta lake opened"
        );
        Ok(sink)
    }
}

/// The object store every table of the lake is opened through: one client, so one
/// credential chain and one connection pool, rather than one of each per table.
pub(super) struct Storage {
    /// The store, rooted at the bucket (or the filesystem root), as delta-rs scopes a
    /// shared store to each table's path itself.
    root: ObjectStoreRef,
    /// The settings' storage options, which each table's log store reads too.
    options: HashMap<String, String>,
}

impl Storage {
    pub(super) fn new(uri: &str, options: &BTreeMap<String, Secret>) -> Result<Self, StoreError> {
        deltalake::aws::register_handlers(None);
        let options: HashMap<String, String> = options
            .iter()
            .map(|(key, value)| (key.clone(), value.expose().to_owned()))
            .collect();
        let open = || StoreError::engine(Operation::Open, Some(uri));
        let mut root = ensure_table_uri(uri).map_err(open())?;
        root.set_path("/");
        let root = store_for(&root, options.clone()).map_err(open())?;
        let root: ObjectStoreRef = Arc::new(RetryReadConflict::new(root));
        Ok(Self { root, options })
    }

    /// The table at `uri`, loaded, or not yet created there.
    pub(super) async fn table(&self, uri: &str) -> Result<DeltaTable, DeltaTableError> {
        let url = ensure_table_uri(uri)?;
        let mut table = DeltaTableBuilder::from_url(url.clone())?
            .with_storage_backend(Arc::clone(&self.root), url)
            .with_storage_options(self.options.clone())
            .build()?;
        match table.load().await {
            Ok(()) | Err(DeltaTableError::NotATable(_)) => Ok(table),
            Err(error) => Err(error),
        }
    }
}

impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Storage").finish_non_exhaustive()
    }
}

/// What opening a table that does not exist does, and how many heights one of its
/// partitions covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Missing {
    /// Creates it, `width` heights to a partition; an existing table must be as wide.
    Create { width: u64 },
    /// Fails: the table is only read, and is as wide as it records.
    Refuse,
}

/// The table of `def` at `uri`, opened to be read, or `None` when none was created there
/// yet: a table only a later run of the indexer, or a backfill, creates.
pub(super) async fn open_existing(
    storage: &Storage,
    uri: String,
    def: &Arc<TableDef>,
) -> Result<Option<Lake>, StoreError> {
    let checkpoints = Arc::new(Semaphore::new(CONCURRENT_CHECKPOINTS));
    open_table_optional(storage, uri, def, checkpoints).await
}

/// Opens an existing table of `def` at `uri` in a single load, returning `Ok(None)` when
/// no table exists there yet. Never writes table properties or reads checkpoint hints.
async fn open_table_optional(
    storage: &Storage,
    uri: String,
    def: &Arc<TableDef>,
    checkpoints: Arc<Semaphore>,
) -> Result<Option<Lake>, StoreError> {
    let name = def.name.as_str();
    if def.position(PARTITION).is_some() {
        return Err(StoreError::Reserved {
            table: name.to_owned(),
            column: PARTITION.to_owned(),
        });
    }
    let expected =
        arrow::delta_schema(def).map_err(StoreError::engine(Operation::Create, Some(name)))?;
    let table = storage
        .table(&uri)
        .await
        .map_err(StoreError::engine(Operation::Open, Some(name)))?;
    if table.version().is_none() {
        return Ok(None);
    }
    check(&table, &expected, name)?;
    let width = partition_width(&table, name)?;
    let arrow =
        arrow::arrow_schema(def).map_err(StoreError::engine(Operation::Create, Some(name)))?;
    Ok(Some(Lake {
        def: Arc::clone(def),
        arrow,
        table,
        width,
        checkpointed: 0,
        checkpoints,
        reopened: Arc::default(),
        commits: Arc::new(AtomicU64::new(1)),
    }))
}

/// Opens the table of `def` at `uri`, creating it when it does not exist as `missing`
/// says, and checks an existing one against its definition and width. Starts no
/// checkpoint: the store starts those for the tables it writes.
pub(super) async fn open_table(
    storage: &Storage,
    uri: String,
    def: &Arc<TableDef>,
    missing: Missing,
    checkpoints: Arc<Semaphore>,
) -> Result<Lake, StoreError> {
    let name = def.name.as_str();
    if def.position(PARTITION).is_some() {
        return Err(StoreError::Reserved {
            table: name.to_owned(),
            column: PARTITION.to_owned(),
        });
    }
    let expected =
        arrow::delta_schema(def).map_err(StoreError::engine(Operation::Create, Some(name)))?;
    let mut table = storage
        .table(&uri)
        .await
        .map_err(StoreError::engine(Operation::Open, Some(name)))?;
    let partitioned = arrow::partitioned(def).is_some();
    let (checkpointed, width) = if table.version().is_none() {
        let Missing::Create { width } = missing else {
            return Err(StoreError::engine(Operation::Open, Some(name))(format!(
                "no table at {uri}"
            )));
        };
        let partitions = partitioned.then(|| PARTITION.to_owned());
        let mut recorded = vec![(STATS_COLUMNS.to_owned(), Some(stats_columns(def)))];
        if partitioned {
            recorded.push((arrow::PARTITION_BLOCKS.to_owned(), Some(width.to_string())));
        }
        table = table
            .create()
            .with_table_name(name)
            .with_columns(expected.fields().cloned())
            .with_partition_columns(partitions)
            // The width is the indexer's own property, which delta-rs does not know.
            .with_raise_if_key_not_exists(false)
            .with_configuration(recorded)
            .await
            .map_err(StoreError::engine(Operation::Create, Some(name)))?;
        (0, width)
    } else {
        check(&table, &expected, name)?;
        match missing {
            Missing::Create { width } => {
                if partitioned {
                    check_width(&table, width, name)?;
                }
                keep_stats(&mut table, def).await?;
                // Only a hint: without it the next checkpoint comes early, which is no reason to
                // stop the run.
                let checkpointed = match last_checkpoint(&table).await {
                    Ok(version) => version.unwrap_or_default(),
                    Err(error) => {
                        warn!(table = name, %error, "lake checkpoint hint unreadable; counting from zero");
                        0
                    }
                };
                (checkpointed, width)
            }
            Missing::Refuse => (0, partition_width(&table, name)?),
        }
    };
    let arrow =
        arrow::arrow_schema(def).map_err(StoreError::engine(Operation::Create, Some(name)))?;
    Ok(Lake {
        def: Arc::clone(def),
        arrow,
        table,
        width,
        checkpointed,
        checkpoints,
        reopened: Arc::default(),
        commits: Arc::new(AtomicU64::new(1)),
    })
}

/// How many heights one partition of the table `name` covers, as its
/// [`PARTITION_BLOCKS`](arrow::PARTITION_BLOCKS) property records it: the default for a
/// table that records none, as every table written before the width was a setting.
fn partition_width(table: &DeltaTable, name: &str) -> Result<u64, StoreError> {
    let snapshot = table
        .snapshot()
        .map_err(StoreError::engine(Operation::Open, Some(name)))?;
    let Some(recorded) = snapshot
        .metadata()
        .configuration()
        .get(arrow::PARTITION_BLOCKS)
    else {
        return Ok(arrow::DEFAULT_PARTITION_BLOCKS);
    };
    recorded.parse().map_err(|_not_a_number| StoreError::Drift {
        table: name.to_owned(),
        difference: format!("its partition width is recorded as `{recorded}`, not a number"),
    })
}

/// Fails when the table `name` is not `width` heights a partition.
fn check_width(table: &DeltaTable, width: u64, name: &str) -> Result<(), StoreError> {
    let stored = partition_width(table, name)?;
    if stored == width {
        return Ok(());
    }
    Err(StoreError::Drift {
        table: name.to_owned(),
        difference: format!(
            "its partitions are {stored} heights wide, not {width}; a table keeps the width \
             it was written with"
        ),
    })
}

/// The table property naming the columns each file keeps statistics on.
/// Delta's own, so every reader and writer follows it.
pub(super) const STATS_COLUMNS: &str = "delta.dataSkippingStatsColumns";

/// The columns every file of `def`'s table keeps statistics on, comma-separated: its
/// block height and its timestamps, the columns a file's rows fall in a narrow range of,
/// so a read filtering on them skips the files outside it.
///
/// Delta's default is the first 32 columns, which left the widest tables, such as
/// `transactions`, with none on their block height, and spent the rest on hashes and
/// addresses whose range in any file is nearly everything. Every file's statistics are
/// held in its table's file list, so they are kept to the columns that pay for it.
fn stats_columns(def: &TableDef) -> String {
    let reorgs = def.id == TableId::Dataset(Table::Reorg);
    let height = def
        .block_number
        .as_deref()
        .or_else(|| reorgs.then_some(REORG_COLUMNS[0]));
    let timestamps = def
        .columns
        .iter()
        .filter(|column| column.kind == ColumnType::Timestamp)
        .map(|column| column.name.as_ref());
    height
        .into_iter()
        .chain(timestamps)
        .collect::<Vec<_>>()
        .join(",")
}

/// Records [`stats_columns`] on `table` when it names others, as a table written before
/// they were chosen does: the files written from then on keep statistics on them, and
/// those already written keep what they have.
async fn keep_stats(table: &mut DeltaTable, def: &TableDef) -> Result<(), StoreError> {
    let wanted = stats_columns(def);
    let stored = table
        .snapshot()
        .map_err(StoreError::engine(Operation::Open, Some(&def.name)))?
        .metadata()
        .configuration()
        .get(STATS_COLUMNS)
        .cloned();
    if stored.as_deref() == Some(wanted.as_str()) {
        return Ok(());
    }
    *table = table
        .clone()
        .set_tbl_properties()
        .with_properties([(STATS_COLUMNS.to_owned(), wanted.clone())].into())
        .with_commit_properties(commit_properties())
        .await
        .map_err(StoreError::engine(Operation::Open, Some(&def.name)))?;
    info!(table = %def.name, columns = %wanted, "lake table keeps statistics on new columns");
    Ok(())
}

/// The version of `table`'s newest checkpoint, as its log's `_last_checkpoint` names it;
/// `None` when it names none. delta-rs reads the same file while loading, but keeps the
/// version to itself.
///
/// The file is only a hint, written after its checkpoint, so it may name an older one:
/// then the next checkpoint comes early, which costs one checkpoint and nothing else.
/// One that does not parse counts as absent, as it does for delta-rs.
async fn last_checkpoint(table: &DeltaTable) -> Result<Option<u64>, DeltaTableError> {
    #[derive(Deserialize)]
    struct Hint {
        version: u64,
    }
    let log_store = table.log_store();
    let path = log_store.log_path().clone().join("_last_checkpoint");
    let read = match log_store
        .object_store(None)
        .get_opts(&path, GetOptions::default())
        .await
    {
        Ok(read) => read,
        Err(ObjectStoreError::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let bytes = read.bytes().await?;
    Ok(serde_json::from_slice::<Hint>(&bytes)
        .ok()
        .map(|hint| hint.version))
}

/// Fails when `table` as stored does not match `expected`, its definition's Delta schema
/// (see [`store_error::check_columns`]). Each column's type and nullability are compared.
fn check(
    table: &DeltaTable,
    expected: &deltalake::kernel::StructType,
    name: &str,
) -> Result<(), StoreError> {
    let found = table
        .snapshot()
        .map_err(StoreError::engine(Operation::Open, Some(name)))?
        .schema();
    let columns = |schema: &deltalake::kernel::StructType| {
        schema
            .fields()
            .map(|field| (field.name().clone(), field.clone()))
            .collect::<Vec<_>>()
    };
    store_error::check_columns(
        name,
        &columns(expected),
        &columns(&found),
        |stored, field| {
            if stored.data_type() != field.data_type() {
                Some(ColumnDrift::Type {
                    found: stored.data_type().to_string(),
                    expected: field.data_type().to_string(),
                })
            } else if stored.is_nullable() != field.is_nullable() {
                Some(ColumnDrift::Nullability)
            } else {
                None
            }
        },
    )
}

/// Fails when `def` lacks any of `columns`, which a startup read names.
fn require(def: &TableDef, columns: &[&str]) -> Result<(), TableError> {
    for column in columns {
        def.require(column)?;
    }
    Ok(())
}

/// How many times a read or list operation is retried after a transient `409 Conflict`.
const MAX_READ_CONFLICT_RETRIES: usize = 5;

/// Starting backoff before the first retry of a read/list `409 Conflict` (doubles each
/// attempt: 200 ms, 400 ms, 800 ms, 1.6 s, 3.2 s).
const INITIAL_READ_CONFLICT_BACKOFF: Duration = Duration::from_millis(200);

/// Wraps an [`ObjectStore`] to retry transient HTTP `409 Conflict` responses on read and
/// list operations.
///
/// Cloudflare R2 occasionally answers `GET` and `LIST` requests with a transient
/// `409 Conflict: error code: 1001`. `object_store` does not retry `409` and maps it to
/// [`ObjectStoreError::AlreadyExists`] on `GET`/`HEAD` (and `Generic` carrying
/// `"409 Conflict"` on `LIST`). Neither is a genuine conflict on a read, so this wrapper
/// retries them with exponential backoff while passing writes straight through
/// (conditional puts rely on `AlreadyExists`).
#[derive(Debug)]
struct RetryReadConflict {
    inner: ObjectStoreRef,
    max_retries: usize,
    initial_backoff: Duration,
}

impl RetryReadConflict {
    fn new(inner: ObjectStoreRef) -> Self {
        Self {
            inner,
            max_retries: MAX_READ_CONFLICT_RETRIES,
            initial_backoff: INITIAL_READ_CONFLICT_BACKOFF,
        }
    }
}

impl std::fmt::Display for RetryReadConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RetryReadConflict({})", self.inner)
    }
}

/// Whether `error` from a read or list call is a transient HTTP `409 Conflict`.
fn is_read_conflict(error: &ObjectStoreError) -> bool {
    match error {
        ObjectStoreError::AlreadyExists { .. } => true,
        ObjectStoreError::Generic { source, .. } => source.to_string().contains("409 Conflict"),
        _ => false,
    }
}

async fn retry_read<T, F, Fut>(
    op: &'static str,
    target: &str,
    max_retries: usize,
    initial_backoff: Duration,
    mut call: F,
) -> ObjectResult<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjectResult<T>>,
{
    let mut attempt = 0;
    let mut backoff = initial_backoff;
    loop {
        match call().await {
            Ok(value) => return Ok(value),
            Err(error) if attempt < max_retries && is_read_conflict(&error) => {
                attempt += 1;
                warn!(
                    op,
                    target,
                    attempt,
                    max_retries,
                    %error,
                    "object store read returned 409 Conflict; retrying"
                );
                if !backoff.is_zero() {
                    tokio::time::sleep(backoff).await;
                }
                backoff = backoff.saturating_mul(2);
            }
            Err(error) => return Err(error),
        }
    }
}

fn retry_list_stream(
    inner: ObjectStoreRef,
    prefix: Option<ObjectPath>,
    offset: Option<ObjectPath>,
    max_retries: usize,
    initial_backoff: Duration,
) -> BoxStream<'static, ObjectResult<ObjectMeta>> {
    struct State {
        inner: ObjectStoreRef,
        prefix: Option<ObjectPath>,
        offset: Option<ObjectPath>,
        stream: BoxStream<'static, ObjectResult<ObjectMeta>>,
        attempt: usize,
        backoff: Duration,
        max_retries: usize,
        initial_backoff: Duration,
        done: bool,
    }

    let stream = match &offset {
        Some(offset) => inner.list_with_offset(prefix.as_ref(), offset),
        None => inner.list(prefix.as_ref()),
    };
    let state = State {
        inner,
        prefix,
        offset,
        stream,
        attempt: 0,
        backoff: initial_backoff,
        max_retries,
        initial_backoff,
        done: false,
    };

    stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        loop {
            match state.stream.next().await {
                Some(Ok(meta)) => {
                    state.offset = Some(meta.location.clone());
                    state.attempt = 0;
                    state.backoff = state.initial_backoff;
                    return Some((Ok(meta), state));
                }
                Some(Err(error))
                    if state.attempt < state.max_retries && is_read_conflict(&error) =>
                {
                    state.attempt += 1;
                    warn!(
                        op = "list",
                        target = state.prefix.as_ref().map_or("", ObjectPath::as_ref),
                        attempt = state.attempt,
                        max_retries = state.max_retries,
                        %error,
                        "object store read returned 409 Conflict; retrying"
                    );
                    if !state.backoff.is_zero() {
                        tokio::time::sleep(state.backoff).await;
                    }
                    state.backoff = state.backoff.saturating_mul(2);
                    state.stream = match &state.offset {
                        Some(after) => state.inner.list_with_offset(state.prefix.as_ref(), after),
                        None => state.inner.list(state.prefix.as_ref()),
                    };
                }
                Some(Err(error)) => {
                    state.done = true;
                    return Some((Err(error), state));
                }
                None => return None,
            }
        }
    })
    .boxed()
}

// `ObjectStore` is declared with `async_trait`, whose signatures are spelled out here
// rather than taking the macro on as a dependency.
impl ObjectStore for RetryReadConflict {
    fn put_opts<'life0, 'life1, 'async_trait>(
        &'life0 self,
        location: &'life1 ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> BoxFuture<'async_trait, ObjectResult<PutResult>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.put_opts(location, payload, opts)
    }

    fn put_multipart_opts<'life0, 'life1, 'async_trait>(
        &'life0 self,
        location: &'life1 ObjectPath,
        opts: PutMultipartOptions,
    ) -> BoxFuture<'async_trait, ObjectResult<Box<dyn MultipartUpload>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.put_multipart_opts(location, opts)
    }

    fn get_opts<'life0, 'life1, 'async_trait>(
        &'life0 self,
        location: &'life1 ObjectPath,
        options: GetOptions,
    ) -> BoxFuture<'async_trait, ObjectResult<GetResult>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let inner = Arc::clone(&self.inner);
        let location = location.clone();
        let max_retries = self.max_retries;
        let initial_backoff = self.initial_backoff;
        Box::pin(async move {
            retry_read(
                "get",
                location.as_ref(),
                max_retries,
                initial_backoff,
                || inner.get_opts(&location, options.clone()),
            )
            .await
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectResult<ObjectPath>>,
    ) -> BoxStream<'static, ObjectResult<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, ObjectResult<ObjectMeta>> {
        retry_list_stream(
            Arc::clone(&self.inner),
            prefix.cloned(),
            None,
            self.max_retries,
            self.initial_backoff,
        )
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, ObjectResult<ObjectMeta>> {
        retry_list_stream(
            Arc::clone(&self.inner),
            prefix.cloned(),
            Some(offset.clone()),
            self.max_retries,
            self.initial_backoff,
        )
    }

    fn list_with_delimiter<'life0, 'life1, 'async_trait>(
        &'life0 self,
        prefix: Option<&'life1 ObjectPath>,
    ) -> BoxFuture<'async_trait, ObjectResult<ListResult>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        let max_retries = self.max_retries;
        let initial_backoff = self.initial_backoff;
        Box::pin(async move {
            let target = prefix.as_ref().map_or("", ObjectPath::as_ref);
            retry_read(
                "list_with_delimiter",
                target,
                max_retries,
                initial_backoff,
                || inner.list_with_delimiter(prefix.as_ref()),
            )
            .await
        })
    }

    fn copy_opts<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        from: &'life1 ObjectPath,
        to: &'life2 ObjectPath,
        options: CopyOptions,
    ) -> BoxFuture<'async_trait, ObjectResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.copy_opts(from, to, options)
    }

    fn rename_opts<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        from: &'life1 ObjectPath,
        to: &'life2 ObjectPath,
        options: RenameOptions,
    ) -> BoxFuture<'async_trait, ObjectResult<()>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.rename_opts(from, to, options)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use deltalake::logstore::object_store::memory::InMemory;
    use deltalake::logstore::object_store::{ObjectStoreExt as _, PutMode};

    use super::*;

    /// An in-memory store that injects a configurable number of `409 Conflict` errors on
    /// reads and lists before delegating to [`InMemory`].
    #[derive(Debug)]
    struct FlakyConflictStore {
        inner: InMemory,
        get_failures: AtomicUsize,
        list_failures: AtomicUsize,
        /// When set, `list` yields this many items from the first page before returning a
        /// `409 Conflict` error, simulating a mid-pagination failure.
        list_fail_after: usize,
        get_calls: AtomicUsize,
        put_calls: AtomicUsize,
    }

    impl FlakyConflictStore {
        fn new(get_failures: usize, list_failures: usize, list_fail_after: usize) -> Self {
            Self {
                inner: InMemory::new(),
                get_failures: AtomicUsize::new(get_failures),
                list_failures: AtomicUsize::new(list_failures),
                list_fail_after,
                get_calls: AtomicUsize::new(0),
                put_calls: AtomicUsize::new(0),
            }
        }
    }

    impl std::fmt::Display for FlakyConflictStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FlakyConflictStore")
        }
    }

    fn conflict_get(location: &ObjectPath) -> ObjectStoreError {
        ObjectStoreError::AlreadyExists {
            path: location.to_string(),
            source: "Server returned non-2xx status code: 409 Conflict: error code: 1001".into(),
        }
    }

    fn conflict_list() -> ObjectStoreError {
        ObjectStoreError::Generic {
            store: "S3",
            source: "Error performing list request: Server returned non-2xx status code: 409 Conflict: error code: 1001".into(),
        }
    }

    fn decrement_if_nonzero(counter: &AtomicUsize) -> bool {
        counter
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
    }

    impl ObjectStore for FlakyConflictStore {
        fn put_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            location: &'life1 ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> BoxFuture<'async_trait, ObjectResult<PutResult>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            self.put_calls.fetch_add(1, Ordering::AcqRel);
            self.inner.put_opts(location, payload, opts)
        }

        fn put_multipart_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            location: &'life1 ObjectPath,
            opts: PutMultipartOptions,
        ) -> BoxFuture<'async_trait, ObjectResult<Box<dyn MultipartUpload>>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.put_multipart_opts(location, opts)
        }

        fn get_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            location: &'life1 ObjectPath,
            options: GetOptions,
        ) -> BoxFuture<'async_trait, ObjectResult<GetResult>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            self.get_calls.fetch_add(1, Ordering::AcqRel);
            if decrement_if_nonzero(&self.get_failures) {
                let err = conflict_get(location);
                return Box::pin(async move { Err(err) });
            }
            self.inner.get_opts(location, options)
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectResult<ObjectPath>>,
        ) -> BoxStream<'static, ObjectResult<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, ObjectResult<ObjectMeta>> {
            let base = self.inner.list(prefix);
            if decrement_if_nonzero(&self.list_failures) {
                let fail_after = self.list_fail_after;
                return base
                    .take(fail_after)
                    .chain(stream::once(async { Err(conflict_list()) }))
                    .boxed();
            }
            base
        }

        fn list_with_offset(
            &self,
            prefix: Option<&ObjectPath>,
            offset: &ObjectPath,
        ) -> BoxStream<'static, ObjectResult<ObjectMeta>> {
            let base = self.inner.list_with_offset(prefix, offset);
            if decrement_if_nonzero(&self.list_failures) {
                let fail_after = self.list_fail_after;
                return base
                    .take(fail_after)
                    .chain(stream::once(async { Err(conflict_list()) }))
                    .boxed();
            }
            base
        }

        fn list_with_delimiter<'life0, 'life1, 'async_trait>(
            &'life0 self,
            prefix: Option<&'life1 ObjectPath>,
        ) -> BoxFuture<'async_trait, ObjectResult<ListResult>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            if decrement_if_nonzero(&self.list_failures) {
                return Box::pin(async { Err(conflict_list()) });
            }
            self.inner.list_with_delimiter(prefix)
        }

        fn copy_opts<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            from: &'life1 ObjectPath,
            to: &'life2 ObjectPath,
            options: CopyOptions,
        ) -> BoxFuture<'async_trait, ObjectResult<()>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            self.inner.copy_opts(from, to, options)
        }
    }

    fn wrap(inner: Arc<FlakyConflictStore>, max_retries: usize) -> RetryReadConflict {
        RetryReadConflict {
            inner,
            max_retries,
            initial_backoff: Duration::ZERO,
        }
    }

    #[tokio::test]
    async fn retries_get_and_head_on_409_conflict_until_success() {
        let flaky = Arc::new(FlakyConflictStore::new(2, 0, 0));
        let path = ObjectPath::from("bsc/logs/part.parquet");
        flaky
            .put(&path, PutPayload::from_static(b"payload"))
            .await
            .expect("seed");
        let store = wrap(Arc::clone(&flaky), 3);

        let bytes = store
            .get(&path)
            .await
            .expect("retried get")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(bytes.as_ref(), b"payload");
        assert_eq!(flaky.get_calls.load(Ordering::Acquire), 3);

        flaky.get_failures.store(1, Ordering::Release);
        let meta = store.head(&path).await.expect("retried head");
        assert_eq!(meta.size, 7);
    }

    #[tokio::test]
    async fn stops_retrying_get_after_max_retries_and_never_retries_not_found() {
        let flaky = Arc::new(FlakyConflictStore::new(5, 0, 0));
        let path = ObjectPath::from("missing");
        let store = wrap(Arc::clone(&flaky), 2);

        let exhausted = store.get(&path).await.expect_err("exhausts retries");
        assert!(matches!(exhausted, ObjectStoreError::AlreadyExists { .. }));
        assert_eq!(flaky.get_calls.load(Ordering::Acquire), 3);

        flaky.get_failures.store(0, Ordering::Release);
        flaky.get_calls.store(0, Ordering::Release);
        let not_found = store.get(&path).await.expect_err("not found");
        assert!(matches!(not_found, ObjectStoreError::NotFound { .. }));
        assert_eq!(flaky.get_calls.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn retries_list_streams_without_duplicates_and_list_with_delimiter() {
        let flaky = Arc::new(FlakyConflictStore::new(0, 2, 1));
        for key in ["p/a", "p/b", "p/c"] {
            flaky
                .put(&ObjectPath::from(key), PutPayload::from_static(b"x"))
                .await
                .expect("seed");
        }
        let store = wrap(Arc::clone(&flaky), 3);
        let prefix = ObjectPath::from("p");

        let keys: Vec<String> = store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .expect("list recovers mid-stream");
        assert_eq!(keys, vec!["p/a", "p/b", "p/c"]);

        flaky.list_failures.store(1, Ordering::Release);
        let listed = store
            .list_with_delimiter(Some(&prefix))
            .await
            .expect("list_with_delimiter retries");
        assert_eq!(listed.objects.len(), 3);
    }

    #[tokio::test]
    async fn never_retries_conditional_put_already_exists() {
        let flaky = Arc::new(FlakyConflictStore::new(0, 0, 0));
        let path = ObjectPath::from("log/0000.json");
        flaky
            .put(&path, PutPayload::from_static(b"v0"))
            .await
            .expect("seed");
        flaky.put_calls.store(0, Ordering::Release);
        let store = wrap(Arc::clone(&flaky), 3);

        let err = store
            .put_opts(
                &path,
                PutPayload::from_static(b"v0-dup"),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect_err("conditional put must fail immediately");
        assert!(matches!(err, ObjectStoreError::AlreadyExists { .. }));
        assert_eq!(flaky.put_calls.load(Ordering::Acquire), 1);
    }
}
