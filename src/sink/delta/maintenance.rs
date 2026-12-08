//! Keeping the lake cheap to read: compacting the partitions the tip has left behind,
//! and deleting the files no commit references any more.
//!
//! At the tip every commit writes a small file per table and partition it touches, a few
//! thousand a day per table, and a reorg's delete rewrites files and leaves the old ones
//! behind. Nothing else merges or removes them, so this task does, beside the writer:
//!
//! - **Compaction.** A partition is finished once the tip is past it by more than the
//!   reorg window: nothing appends to it or deletes from it again. Each finished
//!   partition still holding small files is rewritten into a few large ones, once.
//!   The table with no partition, `reorgs`, is left alone.
//! - **Vacuum.** Files no commit references, and that have not been referenced for
//!   [`vacuum_retention_hours`](super::DeltaSettings::vacuum_retention_hours), are
//!   deleted. The retention is how long a reader may still be reading an older version.
//! - **Log cleanup.** Entries of the transaction log older than the same retention, and
//!   older than a checkpoint that replaces them, are deleted, once a day. delta-rs would
//!   otherwise do it after every commit, listing the whole log each time (see
//!   [`commit_properties`](super::lake::commit_properties)).
//!
//! Vacuum and log cleanup are due a table once a day since they last both succeeded on
//! it, as the table itself records (see [`VACUUMED`]), so neither a restart nor a
//! failure on another table moves the day on; a table they fail on is tried again on
//! the next pass.
//!
//! Each pass reads every table afresh from its newest checkpoint and lets it go once
//! done: a table kept from one pass to the next grows by a batch for every commit it is
//! brought up to date with (see [`Lake::checkpoint_if_due`](super::lake::Lake::checkpoint_if_due)).
//!
//! It is a second writer to the same tables, which the lake's one-writer rule allows
//! because the two never touch the same file: the writer appends to the newest partition
//! and deletes only within the reorg window, and compaction rewrites only finished
//! partitions. Delta's commit conflict check sees that and retries the version race. A
//! failure is logged and tried again on the next pass; it never stops ingest.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use deltalake::checkpoints::cleanup_expired_logs_for;
use deltalake::logstore::LogStoreRef;
use deltalake::logstore::object_store::path::Path as ObjectPath;
use deltalake::logstore::object_store::{ObjectStoreExt as _, PutPayload};
use deltalake::parquet::file::properties::WriterProperties;
use deltalake::{DeltaTable, DeltaTableError, FilterOp, FilterValue, ObjectStoreError};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{info, warn};

use super::arrow::PARTITION;
use super::lake::{Lake, commit_properties};
use crate::metrics;
use crate::window::UndoWindow;

/// How often the task looks for finished partitions to compact.
const COMPACT_EVERY: Duration = Duration::from_hours(1);

/// How often each table is vacuumed and its log cleaned, counted from the last time both
/// succeeded on it.
pub(super) const VACUUM_EVERY: Duration = Duration::from_hours(72);

/// The file size compaction writes towards.
const TARGET_FILE_BYTES: NonZeroU64 = match NonZeroU64::new(128 * 1024 * 1024) {
    Some(bytes) => bytes,
    None => NonZeroU64::MIN,
};

/// How many output files one compaction writes at once. delta-rs defaults to one per
/// core, each holding a decoded partition's worth of rows on its way to a
/// [`TARGET_FILE_BYTES`] file, which beside the running writer is a peak of gigabytes.
/// Compaction runs off the write path, so it can take longer instead.
const COMPACTION_TASKS: usize = 1;

/// A file under this is small: one a tip commit wrote, not one compaction did. A
/// compacted partition holds at most one, the remainder of its last bin.
const SMALL_FILE_BYTES: i64 = 32 * 1024 * 1024;

/// The maintenance task, stopped when the store that started it is dropped.
#[derive(Debug)]
pub(super) struct Maintenance(JoinHandle<()>);

impl Drop for Maintenance {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Cached result of reading a table's `_vacuumed` marker from object storage.
enum VacuumRecord {
    Unchecked,
    Recorded(Option<SystemTime>),
}

/// One table maintained by the background task, with the state needed to skip loading
/// the table from object storage when neither compaction nor vacuum is due.
pub(super) struct Target {
    name: String,
    log_store: LogStoreRef,
    width: u64,
    commits: Arc<AtomicU64>,
    /// The newest finished partition the last successful compaction check saw.
    /// `None` before the first check in this process.
    compacted_through: Option<i64>,
    /// `commits` as of the last successful compaction check.
    compacted_at: u64,
    /// When vacuum and log cleanup last succeeded, cached from `_vacuumed` once so
    /// hourly passes do not `HEAD` object storage.
    last_vacuumed: VacuumRecord,
    /// `commits` as of the last successful vacuum and log cleanup in this process.
    vacuumed_at: u64,
}

impl Target {
    /// Creates a maintenance target for a partitioned [`Lake`] table.
    pub(super) fn for_lake(lake: &Lake) -> Self {
        Self::new(
            lake.def.name.clone(),
            lake.table.log_store(),
            lake.width,
            Arc::clone(&lake.commits),
        )
    }

    /// Creates a maintenance target for a partitioned table.
    pub(super) const fn new(
        name: String,
        log_store: LogStoreRef,
        width: u64,
        commits: Arc<AtomicU64>,
    ) -> Self {
        Self {
            name,
            log_store,
            width,
            commits,
            compacted_through: None,
            compacted_at: 0,
            last_vacuumed: VacuumRecord::Unchecked,
            vacuumed_at: 0,
        }
    }
}

/// Starts maintaining `tables` against the committed tip the writer publishes in `tip`,
/// compacting what the deepest reorg of `window` cannot reach. Files go after `retention`.
pub(super) fn spawn(
    tables: Vec<Target>,
    tip: Arc<AtomicU64>,
    window: UndoWindow,
    retention: Duration,
    writer: WriterProperties,
) -> Maintenance {
    Maintenance(tokio::spawn(run(tables, tip, window, retention, writer)))
}

#[expect(
    clippy::infinite_loop,
    reason = "the task runs until its handle aborts it, and an async fn cannot return `!`"
)]
async fn run(
    mut tables: Vec<Target>,
    tip: Arc<AtomicU64>,
    window: UndoWindow,
    retention: Duration,
    writer: WriterProperties,
) {
    let mut passes = tokio::time::interval_at(Instant::now() + COMPACT_EVERY, COMPACT_EVERY);
    passes.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        passes.tick().await;
        for target in &mut tables {
            let tip = tip.load(Ordering::Acquire);
            maintain(target, tip, window, retention, &writer).await;
        }
    }
}

/// One pass over `target`: compacts what the committed `tip` has finished, and vacuums
/// and cleans its log when they are [due](vacuum_due), recording when both succeed.
///
/// Skips loading the table from object storage when no new partition has finished since
/// the last compaction check (or the table had no commits since) and vacuum is not due.
/// A failure is logged and counted, and the step tried again on the next pass.
#[expect(
    clippy::cognitive_complexity,
    reason = "one pass of steps, each with its own logged failure branch"
)]
pub(super) async fn maintain(
    target: &mut Target,
    tip: u64,
    window: UndoWindow,
    retention: Duration,
    writer: &WriterProperties,
) {
    let name = target.name.as_str();
    let commits = target.commits.load(Ordering::Acquire);
    let newest_finished = newest_finished_partition(tip, target.width, window);
    let need_compact = newest_finished.is_some_and(|newest| match target.compacted_through {
        None => true,
        Some(prev) => newest > prev && commits != target.compacted_at,
    });
    let last_vacuumed = match target.last_vacuumed {
        VacuumRecord::Recorded(recorded) => recorded,
        VacuumRecord::Unchecked => match read_vacuumed(&target.log_store).await {
            Ok(recorded) => {
                target.last_vacuumed = VacuumRecord::Recorded(recorded);
                recorded
            }
            Err(error) => {
                metrics::lake_maintenance_failed("vacuum");
                warn!(table = %name, %error, "lake vacuum record unreadable; retrying next pass");
                return;
            }
        },
    };
    let need_vacuum = due(last_vacuumed, SystemTime::now())
        && !(target.vacuumed_at > 0 && target.vacuumed_at == commits);
    if !need_compact && !need_vacuum {
        return;
    }

    let mut table = DeltaTable::new(Arc::clone(&target.log_store));
    if let Err(error) = table.load().await {
        metrics::lake_maintenance_failed("load");
        warn!(table = %name, %error, "lake table unreadable for maintenance; retrying next pass");
        return;
    }
    let compacted = if need_compact {
        match compact(name, &mut table, target.width, tip, window, writer).await {
            Ok(count) => {
                target.compacted_through = newest_finished;
                target.compacted_at = commits;
                Some(count)
            }
            Err(error) => {
                metrics::lake_maintenance_failed("compact");
                warn!(table = %name, %error, "lake compaction failed; retrying next pass");
                None
            }
        }
    } else {
        Some(0)
    };
    if !need_vacuum {
        return;
    }
    if compacted.is_none()
        && let Err(error) = table.update_state().await
    {
        metrics::lake_maintenance_failed("vacuum");
        warn!(table = %name, %error, "lake state refresh failed; retrying next pass");
        return;
    }
    let vacuumed = vacuum(name, &mut table, retention).await;
    if let Err(error) = &vacuumed {
        metrics::lake_maintenance_failed("vacuum");
        warn!(table = %name, %error, "lake vacuum failed; retrying next pass");
    }
    if !matches!(vacuumed, Ok(0))
        && let Err(error) = table.update_state().await
    {
        metrics::lake_maintenance_failed("log_cleanup");
        warn!(table = %name, %error, "lake state refresh failed; retrying next pass");
        return;
    }
    let cleaned = clean_log(name, &table, retention).await;
    if let Err(error) = &cleaned {
        metrics::lake_maintenance_failed("log_cleanup");
        warn!(table = %name, %error, "lake log cleanup failed; retrying next pass");
    }
    if vacuumed.is_ok() && cleaned.is_ok() {
        match record_vacuumed(&target.log_store).await {
            Ok(()) => {
                target.last_vacuumed = VacuumRecord::Recorded(Some(SystemTime::now()));
                if table.version() == Some(0) {
                    target.vacuumed_at = commits;
                }
            }
            Err(error) => {
                metrics::lake_maintenance_failed("vacuum");
                warn!(table = %name, %error, "lake vacuum not recorded; repeating it next pass");
            }
        }
    }
}

/// Where a table records when vacuum and log cleanup last both succeeded on it: an
/// empty object at the table's root, whose modification time is that moment, put by
/// the object store's own clock.
///
/// Delta's own history cannot tell it: a vacuum with nothing to delete commits
/// nothing, and log cleanup never commits. The name starts with `_`, which Delta
/// readers skip and vacuum leaves alone.
pub(super) const VACUUMED: &str = "_vacuumed";

/// Reads when vacuum and log cleanup last succeeded on `log_store`, or `None` when
/// never recorded.
async fn read_vacuumed(log_store: &LogStoreRef) -> Result<Option<SystemTime>, DeltaTableError> {
    match log_store
        .object_store(None)
        .head(&ObjectPath::from(VACUUMED))
        .await
    {
        Ok(meta) => Ok(Some(SystemTime::from(meta.last_modified))),
        Err(ObjectStoreError::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Whether the table read through `log_store` is due a vacuum and log cleanup: it has
/// never recorded one (see [`VACUUMED`]), or recorded one [`VACUUM_EVERY`] ago or more.
#[cfg(test)]
pub(super) async fn vacuum_due(log_store: &LogStoreRef) -> Result<bool, DeltaTableError> {
    Ok(due(read_vacuumed(log_store).await?, SystemTime::now()))
}

/// Whether a vacuum last recorded at `recorded`, if ever, is due again at `now`. One
/// recorded after `now`, by a store clock ahead of this one, is not.
pub(super) fn due(recorded: Option<SystemTime>, now: SystemTime) -> bool {
    recorded.is_none_or(|recorded| {
        now.duration_since(recorded)
            .is_ok_and(|elapsed| elapsed >= VACUUM_EVERY)
    })
}

/// Records that vacuum and log cleanup both succeeded on the table read through
/// `log_store`, now (see [`VACUUMED`]).
async fn record_vacuumed(log_store: &LogStoreRef) -> Result<(), DeltaTableError> {
    log_store
        .object_store(None)
        .put(&ObjectPath::from(VACUUMED), PutPayload::new())
        .await?;
    Ok(())
}

/// Compacts every partition of the table `name`, `width` heights wide, the committed
/// `tip` has finished that still holds small files, returning how many it compacted. A
/// table with no partition has none to compact.
///
/// The width is the one opening checked the table records, so it is not read again here.
pub(super) async fn compact(
    name: &str,
    table: &mut DeltaTable,
    width: u64,
    tip: u64,
    window: UndoWindow,
    writer: &WriterProperties,
) -> Result<usize, DeltaTableError> {
    let mut small: BTreeMap<i64, usize> = BTreeMap::new();
    for file in table.snapshot()?.snapshot().try_log_data()?.iter() {
        let Some(Some(partition)) = file.partition_values_map().remove(PARTITION) else {
            continue;
        };
        let Ok(partition) = partition.parse::<i64>() else {
            continue;
        };
        if file.size() < SMALL_FILE_BYTES && finished(partition, width, tip, window) {
            *small.entry(partition).or_default() += 1;
        }
    }
    let mut compacted = 0;
    for (partition, files) in small.into_iter().filter(|(_, files)| *files > 1) {
        let value = partition.to_string();
        let filters = [(PARTITION, FilterOp::Eq, FilterValue::Scalar(&value))];
        let (optimized, metrics) = table
            .clone()
            .optimize()
            .with_filters(&filters)
            .with_target_size(TARGET_FILE_BYTES)
            .with_max_concurrent_tasks(COMPACTION_TASKS)
            .with_writer_properties(writer.clone())
            .with_commit_properties(commit_properties())
            .await?;
        *table = optimized;
        compacted += 1;
        info!(
            table = name,
            partition,
            small_files = files,
            removed = metrics.num_files_removed,
            added = metrics.num_files_added,
            "lake partition compacted"
        );
    }
    Ok(compacted)
}

/// The newest partition nothing at `tip` or after can still write to, `None` before
/// partition `0` has finished.
fn newest_finished_partition(tip: u64, width: u64, window: UndoWindow) -> Option<i64> {
    if width == 0 {
        return None;
    }
    let finished_end = tip.checked_sub(window.blocks() as u64)?;
    let count = finished_end / width;
    let newest = count.checked_sub(1)?;
    i64::try_from(newest).ok()
}

/// Whether nothing at `tip` or after can still write to `partition`, `width` heights
/// wide: the tip is past its last height by more than the deepest reorg the pipeline
/// retracts.
fn finished(partition: i64, width: u64, tip: u64, window: UndoWindow) -> bool {
    let Ok(partition) = u64::try_from(partition) else {
        return false;
    };
    (partition + 1)
        .saturating_mul(width)
        .saturating_add(window.blocks() as u64)
        <= tip
}

/// Deletes the files of the table `name` no commit has referenced for `retention`,
/// returning how many.
pub(super) async fn vacuum(
    name: &str,
    table: &mut DeltaTable,
    retention: Duration,
) -> Result<usize, DeltaTableError> {
    let retention = chrono::Duration::from_std(retention).unwrap_or(chrono::Duration::MAX);
    let (vacuumed, metrics) = table
        .clone()
        .vacuum()
        .with_retention_period(retention)
        // The settings' retention is the one that counts, not the table's default.
        .with_enforce_retention_duration(false)
        .with_commit_properties(commit_properties())
        .await?;
    *table = vacuumed;
    if !metrics.files_deleted.is_empty() {
        info!(
            table = name,
            files = metrics.files_deleted.len(),
            "lake files vacuumed"
        );
    }
    Ok(metrics.files_deleted.len())
}

/// Deletes the entries of the table `name`'s transaction log older than `retention`,
/// returning how many. Only entries a checkpoint already replaces go, so every version
/// newer than the oldest checkpoint kept can still be read; the files of older ones are
/// vacuumed after the same `retention` anyway.
pub(super) async fn clean_log(
    name: &str,
    table: &DeltaTable,
    retention: Duration,
) -> Result<usize, DeltaTableError> {
    let Some(version) = table.version() else {
        return Ok(0);
    };
    let cutoff = SystemTime::now()
        .checked_sub(retention)
        .and_then(|cutoff| cutoff.duration_since(SystemTime::UNIX_EPOCH).ok())
        .map_or(0, |cutoff| {
            i64::try_from(cutoff.as_millis()).unwrap_or(i64::MAX)
        });
    let cleaned =
        cleanup_expired_logs_for(version, table.log_store().as_ref(), cutoff, None).await?;
    if cleaned > 0 {
        info!(table = name, entries = cleaned, "lake log cleaned");
    }
    Ok(cleaned)
}
