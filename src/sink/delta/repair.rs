//! What opening reads back, and what it repairs: the ledger's newest blocks, the
//! contracts, and the rows a stopped commit left behind (see the ledger's rules in the
//! module docs).

use std::collections::HashSet;

use alloy_primitives::B256;
use deltalake::arrow::datatypes::DataType as ArrowType;
use deltalake::datafusion::prelude::{cast, ident};
use futures_util::stream::{self, StreamExt as _, TryStreamExt as _};
use tokio::time::Instant;
use tracing::{info, warn};

use super::expr::{at_or_above, in_texts, of_blocks, texts, texts_of, uint, uints};
use super::handoff::handoffs;
use super::lake::{CONTRACT_STREAMS, STARTUP_STREAMS};
use super::{CONCURRENT_TABLES, DeltaSink};
use crate::sink::store_error::{InvalidStoredValue, StoreError};
use crate::sink::table::{CONTRACT_COLUMNS, REORG_COLUMNS, Table, TableId};
use crate::sink::{StoredContract, hex, millis};
use crate::wire::envelope::{BlockMeta, Handoff};

impl DeltaSink {
    /// The contracts discovered on this chain that the lake holds, every one canonical:
    /// one created in an orphaned block was deleted with it, and one the ledger does not
    /// name was deleted when the store opened.
    pub(super) async fn contracts(&self) -> Result<Vec<StoredContract>, StoreError> {
        let batches = self
            .lake(Table::Contract)
            .read_over(CONTRACT_STREAMS, |frame| {
                // Ordered, so a restore reads the rows the same way every time.
                let [protocol, name, address, block_hash, block_number, log_index] =
                    CONTRACT_COLUMNS;
                let mut columns = texts_of(&[protocol, name, address, block_hash]);
                columns.push(cast(ident(block_number), ArrowType::UInt64).alias(block_number));
                columns.push(cast(ident(log_index), ArrowType::UInt64).alias(log_index));
                frame
                    .sort(vec![ident("dedupe_key").sort(true, false)])?
                    .select(columns)
            })
            .await?;
        let mut contracts = Vec::new();
        for batch in &batches {
            let protocol = texts(batch, 0, "contracts.protocol")?;
            let name = texts(batch, 1, "contracts.name")?;
            let address = texts(batch, 2, "contracts.address")?;
            let block_hash = texts(batch, 3, "contracts.block_hash")?;
            let block_number = uints(batch, 4, "contracts.block_number")?;
            let log_index = uints(batch, 5, "contracts.log_index")?;
            for row in 0..batch.num_rows() {
                contracts.push(StoredContract {
                    protocol: protocol.value(row).to_owned(),
                    name: name.value(row).to_owned(),
                    address: InvalidStoredValue::parse("contracts.address", address.value(row))?,
                    block_hash: InvalidStoredValue::parse(
                        "contracts.block_hash",
                        block_hash.value(row),
                    )?,
                    block_number: block_number.value(row),
                    log_index: log_index.value(row),
                });
            }
        }
        Ok(contracts)
    }

    /// The contracts backfills handed the running indexer that the lake holds, each with
    /// the first block decoded with it.
    pub(super) async fn handoffs(&self) -> Result<Vec<Handoff>, StoreError> {
        handoffs(self.lake(Table::Handoff)).await
    }

    /// Deletes the rows of blocks `ledger` does not name, at or above its oldest height:
    /// what a commit that stopped part-way appended before its ledger entry, or a
    /// retraction or rewind left once its blocks were out of the ledger (see [`Step`]).
    /// With no ledger at all, every block row is such a row.
    ///
    /// Looking no lower than the ledger's oldest block misses none. Every row a stop
    /// leaves unnamed is above the ledger's tip as the stop left it: a commit's new
    /// blocks are above the tip it started from, or at the heights of orphans it took
    /// out of the ledger first, which leaves the tip below them; a rewind's blocks are
    /// above the height it took the tip to. And the ledger does not move on before the
    /// rows are deleted, since this runs at every open, before anything is written: the
    /// window the ledger is read in only slides with later commits' entries, and each of
    /// those follows an open that already deleted what the stop left.
    ///
    /// [`Step`]: super::Step
    ///
    /// Every block table is read, so the reads overlap, each over [`STARTUP_STREAMS`]
    /// streams; a stray row is rare, and its delete runs once they are done.
    ///
    /// Returns the contracts the lake keeps once repaired, for a restore: they are read
    /// beside the scan, and again only if the repair deleted some of them.
    pub(super) async fn repair(
        &mut self,
        ledger: &[BlockMeta],
    ) -> Result<Vec<StoredContract>, StoreError> {
        let scanned = Instant::now();
        let named: HashSet<String> = ledger.iter().map(|block| hex(&block.hash)).collect();
        let floor = ledger.first().map(|block| block.height);
        let ledger_id = TableId::Dataset(Table::AcceptedBlock);
        let scan = stream::iter(self.lakes.iter().enumerate())
            .filter(|(_, lake)| std::future::ready(lake.def.id != ledger_id))
            .filter_map(|(position, lake)| {
                std::future::ready(
                    lake.block_columns()
                        .map(|columns| (position, lake, columns)),
                )
            })
            .map(|(position, lake, (hash, number))| {
                let named = &named;
                async move {
                    let batches = lake
                        .read_over(STARTUP_STREAMS, |frame| {
                            let frame = match floor {
                                Some(floor) => {
                                    frame.filter(at_or_above(number, floor, lake.width))?
                                }
                                None => frame,
                            };
                            frame.select(texts_of(&[hash]))?.distinct()
                        })
                        .await?;
                    let mut stray = Vec::new();
                    for batch in &batches {
                        let hashes = texts(batch, 0, "block_hash")?;
                        stray.extend(
                            hashes
                                .iter()
                                .flatten()
                                .filter(|block| !named.contains(*block))
                                .map(str::to_owned),
                        );
                    }
                    Ok::<_, StoreError>((position, stray))
                }
            })
            .boxed()
            .buffered(CONCURRENT_TABLES)
            .try_filter(|(_, stray)| std::future::ready(!stray.is_empty()))
            .try_collect::<Vec<(usize, Vec<String>)>>();
        let (strays, mut contracts) = tokio::try_join!(scan, self.contracts())?;
        let scanned = scanned.elapsed();
        let contract_position = self.position(Table::Contract);
        let contracts_repaired = strays
            .iter()
            .any(|(position, _)| *position == contract_position);
        let deleted = Instant::now();
        let tables = strays.len();
        let stray_by_pos: std::collections::HashMap<usize, Vec<String>> =
            strays.into_iter().collect();
        let writer = &self.writer;
        let mut ops = Vec::with_capacity(stray_by_pos.len());
        for (position, lake) in self.lakes.iter_mut().enumerate() {
            let Some(stray) = stray_by_pos.get(&position) else {
                continue;
            };
            warn!(
                table = lake.name(),
                blocks = stray.len(),
                "deleting rows a stopped commit left behind"
            );
            let Some(columns) = lake.block_columns() else {
                continue;
            };
            let predicate = of_blocks(columns, stray, floor, lake.width);
            ops.push(lake.delete(writer, predicate));
        }
        stream::iter(ops)
            .buffer_unordered(CONCURRENT_TABLES)
            .try_collect::<()>()
            .await?;
        if contracts_repaired {
            contracts = self.contracts().await?;
        }
        let deleted = deleted.elapsed();
        let reorgs = Instant::now();
        self.repair_reorgs(ledger).await?;
        info!(
            stray_tables = tables,
            scan_ms = millis(scanned),
            delete_ms = millis(deleted),
            reorgs_ms = millis(reorgs.elapsed()),
            "lake checked for rows a stopped commit left behind"
        );
        Ok(contracts)
    }

    /// Deletes the `reorgs` rows of retractions that never finished: ones whose orphaned
    /// blocks `ledger` still names. A commit writes a retraction's row before it takes the
    /// orphans out of the ledger, so a stop in between leaves such a row; the restart
    /// resumes on top of the orphans, detects the reorg again, and records it once.
    ///
    /// A block orphaned and later canonical again is named by the ledger too, so its
    /// first retraction's row is deleted here as well. That costs an audit row, never a
    /// block's data.
    async fn repair_reorgs(&mut self, ledger: &[BlockMeta]) -> Result<(), StoreError> {
        let Some(floor) = ledger.first().map(|block| block.height) else {
            return Ok(());
        };
        let named: HashSet<B256> = ledger.iter().map(|block| block.hash).collect();
        let position = self.positions[&TableId::Dataset(Table::Reorg)];
        let [height, dedupe_key, orphaned_hashes] = REORG_COLUMNS;
        // A retraction's height is its lowest orphan's, so an unfinished one is at or
        // above the ledger's oldest block.
        let batches = self.lakes[position]
            .read(|frame| {
                frame
                    .filter(ident(height).gt_eq(uint(floor)))?
                    .select(texts_of(&[dedupe_key, orphaned_hashes]))
            })
            .await?;
        let mut unfinished = Vec::new();
        for batch in &batches {
            let keys = texts(batch, 0, "reorgs.dedupe_key")?;
            let orphans = texts(batch, 1, "reorgs.orphaned_hashes")?;
            for row in 0..batch.num_rows() {
                let orphans: Vec<B256> =
                    serde_json::from_str(orphans.value(row)).map_err(|_unparsed| {
                        InvalidStoredValue::new("reorgs.orphaned_hashes", orphans.value(row))
                    })?;
                if orphans.iter().any(|hash| named.contains(hash)) {
                    unfinished.push(keys.value(row).to_owned());
                }
            }
        }
        if unfinished.is_empty() {
            return Ok(());
        }
        warn!(
            rows = unfinished.len(),
            "deleting retractions a stopped commit left unfinished"
        );
        self.lakes[position]
            .delete(&self.writer, in_texts(dedupe_key, &unfinished))
            .await
    }
}
