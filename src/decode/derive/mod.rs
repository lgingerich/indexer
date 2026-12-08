//! Rows computed from decoded logs: the last step of decoding a record.
//!
//! A [`Derivation`] reads one or more events of one protocol's contract and writes one
//! table: rows per decoded record, one for most and one per array entry for some, computed
//! from that record alone, and, for a derivation that needs it, its transaction's input:
//! an oracle that emits only which feed it updated carries the price in its calldata.
//! Nothing is carried from one record to the next, so a derived row belongs to its log's
//! block like the decoded row it came from. A `reorg` deletes it
//! by that block, a restart has nothing to restore, and any store, the lake included, can
//! hold it.
//!
//! The [`Catalog`](super::Catalog) declares the table of every derivation whose event's
//! exact signature a manifest declares, beside the event tables, and the
//! [`DecodingSink`](super::DecodingSink) publishes each record's derived rows right after
//! it, so they commit with its block. The rows go to the stores that list the table, as
//! decoded rows go to the stores that list theirs.
//!
//! A derivation is Rust code in this module, one directory per protocol and one file per
//! table, reading its record with the helpers in `value`. It pins the event's
//! full signature, so an ABI that retyped an argument leaves the table undeclared and a
//! store listing it fails at startup. It reads each argument by position and name, so one
//! that moved under an unchanged signature is caught at its first record. A record a
//! derivation cannot read, or whose transaction's input does not hold what it reads,
//! derives nothing and is logged; the decoded record still commits.
//!
//! A derivation writes each value beside its column's name, so two columns of one type
//! cannot trade values unseen: the pair moves together, or the names give it away. A row
//! that does not fit its table is a bug in the derivation, and stops the run: one that
//! does not name the table's columns in order is refused here, and one whose value does
//! not fit its column by the store.
//!
//! # Removing it
//!
//! Derivations run in the indexer so app data reaches Postgres within a second of its
//! block. Should they ever move elsewhere, taking them out is this directory and its
//! hooks in `decode`:
//!
//! - `mod derive` in `decode/mod.rs`.
//! - `Catalog::add_derivations`, which declares their tables and binds them, its call
//!   in `Catalog::load`, and the `Catalog::derivations` field, in `catalog/mod.rs`.
//! - `Record::event`, which names the event a record decoded as, in `decoder.rs`.
//! - The `derivations` field of `DecodingSink` and its `rows` call, the last
//!   transaction it keeps for a row's sender and recipient, and the test of a derived
//!   row, in `sink.rs`.
//! - `fixtures::metric`, in `fixtures.rs`.
//! - `metrics::derive_failed`.
//!
//! What carries a derived row to the stores is generic and can go with them:
//! `Event::Derived` in `wire::envelope`, and `Derived` and `DerivedField` in
//! `wire::datasets::evm`; `TableId::Derived`, `Schema::add_derived`,
//! `Schema::derived_table`, `Schema::derived_row`, and the
//! `UnknownTable`, `Field`, and `NotADataset` table errors in `sink::table`; and the
//! `Event::Derived` and `TableId::Derived` arms in `sink::route`, `sink::progress`, and
//! `sink::table::datasets`.

pub(super) mod metric;
mod value;

use std::collections::HashMap;
use std::sync::OnceLock;

use alloy_primitives::{Address, Bytes, TxHash};
use tracing::warn;

use super::abi::EventKey;
use super::catalog::EntryId;
use crate::metrics;
use crate::sink::table::ColumnType;
use crate::wire::datasets::evm::{Decoded, Derived, DerivedField};
use crate::wire::envelope::ChainId;
use crate::wire::typed::TypedValue;

/// Every derivation the indexer has.
pub(super) const DERIVATIONS: &[Derivation] = &[
    metric::SWAPS,
    metric::BIN_FILLS,
    metric::LIQUIDITY,
    metric::POOL_BINS,
    metric::ORACLE_PRICES,
    metric::COMPRESSED_ORACLE_PRICES,
];

/// One table computed from decoded events of one contract: rows per record, from that
/// record alone.
#[derive(Debug, Clone, Copy)]
pub(super) struct Derivation {
    /// The protocol whose events it reads, as its manifest names it.
    pub(super) protocol: &'static str,
    /// The contract that emits them, as the catalog names it.
    pub(super) contract: &'static str,
    /// Each event's canonical signature, for example `Swap(address,address,uint256)`.
    /// The table is declared only when the catalog declares every one.
    pub(super) signatures: &'static [&'static str],
    /// The table it writes.
    pub(super) table: &'static str,
    /// The table's own columns, in order: what follows the log's columns. Every row names
    /// them, in this order.
    pub(super) columns: &'static [(&'static str, ColumnType)],
    /// The indexes the app's reads need, each its columns in order, beside the ones every
    /// table has by block.
    pub(super) indexes: &'static [&'static [&'static str]],
    /// One record's rows, given the index in `signatures` of the event it decoded as and
    /// its transaction (`Sent`), `None` when the transaction was not fetched. A record may
    /// derive none.
    pub(super) derive: fn(&Decoded, usize, Option<&Sent>) -> Result<Vec<Row>, DeriveError>,
}

/// One derived row: each of its table's columns, by name, with its value.
pub(super) type Row = Vec<(&'static str, TypedValue)>;

impl Derivation {
    /// The rows `decoded`, a record of signature `signature` of [`Self::signatures`],
    /// derives, numbered in order.
    ///
    /// # Errors
    ///
    /// Returns [`DeriveError::Argument`] when an argument is missing, misnamed, of another
    /// type, or out of the range the contract keeps it in, [`DeriveError::Input`] when the
    /// transaction's input does not hold what the derivation reads, and
    /// [`DeriveError::Columns`] when a row does not name the table's columns in order.
    fn rows(
        &self,
        decoded: &Decoded,
        signature: usize,
        sent: Option<&Sent>,
    ) -> Result<Vec<Derived>, DeriveError> {
        (self.derive)(decoded, signature, sent)?
            .into_iter()
            .zip(0..)
            .map(|(values, row)| {
                let names = values.iter().map(|&(name, _)| name);
                if !names.clone().eq(self.columns.iter().map(|&(name, _)| name)) {
                    return Err(DeriveError::Columns {
                        table: self.table,
                        names: names.collect(),
                    });
                }
                Ok(Derived {
                    table: std::borrow::Cow::Borrowed(self.table),
                    address: decoded.address,
                    transaction_hash: decoded.transaction_hash,
                    transaction_index: decoded.transaction_index,
                    log_index: decoded.log_index,
                    row,
                    transaction_from_address: sent.map(|sent| sent.from),
                    transaction_to_address: sent.and_then(|sent| sent.to),
                    fields: values
                        .into_iter()
                        .map(|(name, value)| DerivedField {
                            name: std::borrow::Cow::Borrowed(name),
                            value,
                        })
                        .collect(),
                    block_number: decoded.block_number,
                    block_hash: decoded.block_hash,
                    block_timestamp: decoded.block_timestamp,
                })
            })
            .collect()
    }
}

/// Why a decoded record derived no row: the derivation could not read it, or computed a
/// row that does not match its own table.
#[derive(Debug, thiserror::Error)]
pub enum DeriveError {
    /// The record has no argument `name` at `position` of the type the derivation reads.
    #[error("argument {position} is not {expected} named {name}")]
    Argument {
        /// The argument's position among all the event's inputs.
        position: usize,
        /// The argument's name in the ABI.
        name: &'static str,
        /// The type the derivation reads there.
        expected: &'static str,
    },
    /// The record's transaction input does not hold what the derivation reads there, or
    /// the transaction was not fetched.
    #[error("the transaction's input {reason}")]
    Input {
        /// What the input lacks.
        reason: &'static str,
    },
    /// A row does not name its table's columns in order: one short, one over, or two
    /// swapped. A bug in the derivation, which stops the run rather than storing a row
    /// short, shifted, or with values under each other's columns.
    #[error("a {table} row names columns {names:?}, not its table's in order")]
    Columns {
        /// The table.
        table: &'static str,
        /// The columns the row names, in its order.
        names: Vec<&'static str>,
    },
}

/// The transaction a log came from, as ingest forwarded it just before its logs: whose
/// sender and recipient every derived row carries, and whose input a derivation may read.
#[derive(Debug, Clone)]
pub(crate) struct Sent {
    /// The transaction.
    pub(crate) hash: TxHash,
    /// The account that sent it.
    pub(crate) from: Address,
    /// Its recipient, `None` for a contract creation, as Allium's `to_address` is.
    ///
    /// A derived row's `transaction_to_address` is also `None` when the transaction was
    /// not fetched, which an `Option<Sent>` of `None` stands for; its
    /// `transaction_from_address`, set for every fetched transaction, tells the two apart.
    pub(crate) to: Option<Address>,
    /// Its calldata.
    pub(crate) input: Bytes,
    /// Cached Pyth Lazer feeds parsed from `input` on first lookup in this transaction.
    lazer: OnceLock<HashMap<u32, metric::oracle_prices::Stored>>,
    /// Cached `CompressedOracle` newest slot words parsed from `input` on first lookup.
    compressed: OnceLock<HashMap<u8, ([u8; 32], u64)>>,
}

impl Sent {
    /// Constructs a `Sent` transaction with empty lazy calldata caches.
    #[must_use]
    pub(crate) const fn new(
        hash: TxHash,
        from: Address,
        to: Option<Address>,
        input: Bytes,
    ) -> Self {
        Self {
            hash,
            from,
            to,
            input,
            lazer: OnceLock::new(),
            compressed: OnceLock::new(),
        }
    }

    /// Looks up a Pyth Lazer feed in this transaction's calldata, parsing all payloads at
    /// most once per transaction.
    fn lazer_stored(&self, feed: u32) -> Option<metric::oracle_prices::Stored> {
        self.lazer
            .get_or_init(|| metric::oracle_prices::parse_all_lazer(&self.input))
            .get(&feed)
            .copied()
    }

    /// Looks up the newest `CompressedOracle` word for `slot` in this transaction's
    /// calldata, scanning the slot words at most once per transaction.
    fn compressed_slot(&self, slot: u8) -> Option<([u8; 32], u64)> {
        self.compressed
            .get_or_init(|| metric::compressed_oracle_prices::index_slots(&self.input))
            .get(&slot)
            .copied()
    }
}

/// The derivations a catalog declares, each bound at load to the catalog entry and the
/// events it reads, so a decoded record finds its derivations in O(1) by `(EntryId, EventKey)`.
#[derive(Debug, Clone, Default)]
pub(super) struct Derivations {
    bound: HashMap<(EntryId, EventKey), Vec<(usize, Derivation)>>,
}

impl Derivations {
    /// Whether no derivation is bound.
    #[cfg(feature = "delta")]
    pub(super) fn is_empty(&self) -> bool {
        self.bound.is_empty()
    }

    /// Prunes derivations whose table does not satisfy `keep`.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&str) -> bool) {
        self.bound.retain(|_, entries| {
            entries.retain(|(_, derivation)| keep(derivation.table));
            !entries.is_empty()
        });
    }

    /// Whether any derivation is bound to `(entry, event)`.
    pub(super) fn has(&self, entry: EntryId, event: EventKey) -> bool {
        self.bound.contains_key(&(entry, event))
    }

    /// Runs `derivation` on every record of `entry` decoded as one of `events`, each the
    /// index in its `signatures` of the event's signature and the event's key.
    pub(super) fn bind(
        &mut self,
        derivation: Derivation,
        entry: EntryId,
        events: impl IntoIterator<Item = (usize, EventKey)>,
    ) {
        for (signature, event) in events {
            self.bound
                .entry((entry, event))
                .or_default()
                .push((signature, derivation));
        }
    }

    /// The rows `decoded`, a record of `entry` decoded as `event`, derives from every
    /// derivation bound to that event, each carrying `sent`'s sender and recipient, or
    /// neither when the transaction was not fetched.
    ///
    /// A record a derivation cannot read, or whose transaction's input does not hold what
    /// it reads, is logged and derives nothing from it.
    ///
    /// # Errors
    ///
    /// Returns [`DeriveError::Columns`] when a derivation computes a row that does not
    /// match its table, a bug in it that stops the run.
    pub(super) fn rows(
        &self,
        chain: &ChainId,
        key: (EntryId, EventKey),
        decoded: &Decoded,
        sent: Option<&Sent>,
    ) -> Result<Vec<Derived>, DeriveError> {
        let Some(entries) = self.bound.get(&key) else {
            return Ok(Vec::new());
        };
        let mut derived = Vec::new();
        for &(signature, derivation) in entries {
            match derivation.rows(decoded, signature, sent) {
                Ok(rows) => derived.extend(rows),
                Err(error @ DeriveError::Columns { .. }) => return Err(error),
                Err(error @ (DeriveError::Argument { .. } | DeriveError::Input { .. })) => {
                    metrics::derive_failed(derivation.table);
                    warn!(%chain, table = derivation.table, address = %decoded.address,
                        block = decoded.block_number, block_hash = %decoded.block_hash,
                        transaction = %decoded.transaction_hash,
                        log_index = decoded.log_index, %error,
                        "derivation failed; keeping the decoded record");
                }
            }
        }
        Ok(derived)
    }
}

#[cfg(test)]
mod tests {
    use alloy_primitives::U256;

    use crate::decode::fixtures::metric::swap;
    use crate::decode::fixtures::shipped;
    use crate::wire::datasets::evm::Decoded;
    use crate::wire::envelope::ChainId;
    use crate::wire::typed::TypedValue;

    use super::metric::SWAPS;
    use super::{DERIVATIONS, Derivation, Derivations, DeriveError, Row};

    /// Every derivation's pinned signature is declared in the shipped protocols, so the
    /// catalog declares its table: an ABI edit that changes the event fails here, not at
    /// a deploy.
    #[test]
    fn the_shipped_protocols_declare_every_derived_table() {
        let catalog = shipped("robinhood");
        for derivation in DERIVATIONS {
            assert!(
                catalog.schema().derived_table(derivation.table).is_some(),
                "{}",
                derivation.table
            );
        }
    }

    /// The shipped catalog binds a pool `Swap` to its derivation by the pool's entry and
    /// the event's key: the record derives its row as that event, and nothing as another
    /// event or another contract's.
    #[test]
    fn a_record_derives_from_the_derivations_bound_to_its_event() {
        let catalog = shipped("robinhood");
        let chain = ChainId::new("robinhood");
        let pool = catalog
            .entry("metric_v1", "MetricOmmPool")
            .expect("the pool");
        let factory = catalog
            .entry("metric_v1", "MetricOmmPoolFactory")
            .expect("the factory");
        let swap = swap(U256::ZERO, U256::ZERO, U256::ZERO);
        let rows = |event| {
            catalog
                .derivations
                .rows(&chain, event, &swap, None)
                .expect("rows")
                .into_iter()
                .map(|row| row.table)
                .collect::<Vec<_>>()
        };
        assert_eq!(rows((pool, (swap.selector, 3))), [SWAPS.table]);
        assert!(
            rows((pool, (swap.selector, 2))).is_empty(),
            "another topic count"
        );
        assert!(
            rows((factory, (swap.selector, 3))).is_empty(),
            "another contract"
        );
    }

    /// A record whose arguments the derivation cannot read derives nothing, rather than
    /// failing or guessing.
    #[test]
    fn an_unreadable_record_derives_nothing() {
        let chain = ChainId::new("base");
        let mut swap = swap(U256::ZERO, U256::ZERO, U256::ZERO);
        let event = (0, (swap.selector, 3));
        let mut derivations = Derivations::default();
        derivations.bind(SWAPS, event.0, [(0, event.1)]);
        let rows = |record: &Decoded| derivations.rows(&chain, event, record, None).expect("rows");
        assert_eq!(rows(&swap).len(), 1);
        swap.body[0].value = TypedValue::Bool { value: true };
        assert_eq!(rows(&swap), []);
    }

    /// A row that does not name its table's columns in order is refused as a bug in the
    /// derivation: one value short, one over, or two of one type swapped, rather than
    /// stored short, shifted, or with values under each other's columns.
    #[test]
    fn a_row_not_naming_its_columns_in_order_is_an_error() {
        fn short(
            decoded: &Decoded,
            signature: usize,
            sent: Option<&super::Sent>,
        ) -> Result<Vec<Row>, DeriveError> {
            let mut rows = (SWAPS.derive)(decoded, signature, sent)?;
            for row in &mut rows {
                row.pop();
            }
            Ok(rows)
        }
        fn swapped(
            decoded: &Decoded,
            signature: usize,
            sent: Option<&super::Sent>,
        ) -> Result<Vec<Row>, DeriveError> {
            let mut rows = (SWAPS.derive)(decoded, signature, sent)?;
            for row in &mut rows {
                row.swap(2, 3);
            }
            Ok(rows)
        }
        let chain = ChainId::new("base");
        let swap = swap(U256::ZERO, U256::ZERO, U256::ZERO);
        let declared: Vec<&str> = SWAPS.columns.iter().map(|&(name, _)| name).collect();
        let mut exchanged = declared.clone();
        exchanged.swap(2, 3);
        for (case, derivation, expected) in [
            (
                "a surplus value",
                Derivation {
                    columns: &SWAPS.columns[1..],
                    ..SWAPS
                },
                declared.clone(),
            ),
            (
                "a missing value",
                Derivation {
                    derive: short,
                    ..SWAPS
                },
                declared[..declared.len() - 1].to_vec(),
            ),
            (
                "amount0_raw and amount1_raw swapped",
                Derivation {
                    derive: swapped,
                    ..SWAPS
                },
                exchanged,
            ),
        ] {
            let event = (0, (swap.selector, 3));
            let mut derivations = Derivations::default();
            derivations.bind(derivation, event.0, [(0, event.1)]);
            match derivations.rows(&chain, event, &swap, None) {
                Err(DeriveError::Columns { table, names }) => {
                    assert_eq!((table, names), (SWAPS.table, expected), "{case}");
                }
                other => panic!("{case}: {other:?}"),
            }
        }
    }
}
