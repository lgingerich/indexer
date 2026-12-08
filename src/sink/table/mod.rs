//! The tables a store persists, declared once and rendered by every store.
//!
//! A table is a [`TableDef`]: a name, typed columns, the indexes a store should build,
//! and the column a reorg deletes by. Dataset tables are declared with a
//! `DatasetBuilder` that pairs each column with the field it
//! reads, so the column's type and nullability come from the field's Rust type through
//! [`Cell`] and cannot disagree with the values written into it. Each decoded event gets a
//! table generated from its ABI at startup (see [`Schema::add_event`]), and each
//! derivation one declared by the catalog (see [`Schema::add_derived`]).
//!
//! Nothing here knows SQL. A store maps [`ColumnType`] to its own types and renders the
//! statements (see `sink::sql`); a future store reads the same definitions.
//!
//! # Column types
//!
//! [`ColumnType`] is what every target can express:
//!
//! - [`Uint`](ColumnType::Uint) — block numbers, indices, gas amounts: 64-bit unsigned.
//! - [`Int`](ColumnType::Int) — a decoded `int8` through `int64`, such as a Uniswap tick.
//! - [`BigInt`](ColumnType::BigInt) — an exact integer up to 256 bits, signed or not:
//!   wei amounts, prices, difficulty, and decoded `uint256` arguments. Numeric, as Allium
//!   stores them, so a consumer sums without a cast.
//! - [`Text`](ColumnType::Text) — hashes, addresses, and bytes as the node's `0x` hex, and
//!   plain text.
//! - [`Bool`](ColumnType::Bool) and [`Timestamp`](ColumnType::Timestamp), a UTC instant
//!   with second precision.
//! - [`List`](ColumnType::List) — a decoded array of scalars, each element typed.
//! - [`Document`](ColumnType::Document) — JSON, for a value that does not flatten.
//!
//! Absence is not a type. A field the chain does not have is [`Value::Null`] in a column
//! that otherwise holds its real type.

mod cell;
mod datasets;
mod events;
mod session;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use alloy_primitives::B256;

use crate::wire::datasets::evm::Decoded;
use crate::wire::envelope::{BlockMeta, ChainId, Event};

pub use cell::{Cell, Timestamp, Value};
pub use datasets::{CONTRACT_COLUMNS, HANDOFF_COLUMNS, LEDGER_COLUMNS, REORG_COLUMNS};
pub use events::snake_case;
pub use session::{Session, SessionEvent};

/// What a column holds, in the vocabulary every target shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    /// A 64-bit unsigned integer: a block number, an index, or a gas amount.
    Uint,
    /// A 64-bit signed integer: a decoded `int8` through `int64`.
    Int,
    /// An exact integer up to 256 bits, signed or not.
    BigInt,
    /// `0x` hex or plain text.
    Text,
    /// A boolean.
    Bool,
    /// A UTC instant, to the second.
    Timestamp,
    /// A list of one scalar type. Build one with [`list`](Self::list), which keeps the
    /// element a scalar.
    List(&'static Self),
    /// A structured value that does not flatten, as JSON.
    Document,
}

impl ColumnType {
    /// A list of `element`, or `None` when `element` is not one of the scalars an ABI
    /// array holds: a list of lists or of documents is a document instead.
    #[must_use]
    pub const fn list(element: Self) -> Option<Self> {
        Some(Self::List(match element {
            Self::Uint => &Self::Uint,
            Self::Int => &Self::Int,
            Self::BigInt => &Self::BigInt,
            Self::Text => &Self::Text,
            Self::Bool => &Self::Bool,
            Self::Timestamp | Self::List(_) | Self::Document => return None,
        }))
    }
}

/// One column of a table: its name, what it stores, and whether a row may leave it null.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The name. A chain field keeps its chain name (`from_address` rather than `from`,
    /// since `from` is a SQL keyword).
    pub name: Cow<'static, str>,
    /// What the column holds.
    pub kind: ColumnType,
    /// Whether a row may hold [`Value::Null`] here; a store renders the rest `NOT NULL`.
    pub nullable: bool,
}

impl Column {
    /// A column named `name`.
    #[must_use]
    pub fn new(name: impl Into<Cow<'static, str>>, kind: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            kind,
            nullable,
        }
    }
}

/// Every dataset table, by name. A store files a row under its table's [`TableId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Table {
    /// Block headers and metadata.
    Block,
    /// Transactions, from their block's array, each joined to its receipt.
    Transaction,
    /// Logs, one row per log.
    Log,
    /// Decoded event records, whose arguments ride as documents in their raw ABI form.
    Decoded,
    /// Contracts discovered from a factory's creation event.
    Contract,
    /// Reorg markers: which block hashes stopped being canonical.
    Reorg,
    /// Accepted block identities: the ledger a restart resumes from.
    AcceptedBlock,
    /// What each run of the store decoded, from the first block it wrote: see
    /// [`Session`].
    Session,
    /// The contracts a backfill handed the running indexer, each with the first block it
    /// decoded them in: see [`Handoff`](crate::wire::envelope::Handoff).
    Handoff,
}

impl Table {
    /// Every dataset table, in the order a store creates them.
    pub const ALL: [Self; 9] = [
        Self::Block,
        Self::Transaction,
        Self::Log,
        Self::Decoded,
        Self::Contract,
        Self::Reorg,
        Self::AcceptedBlock,
        Self::Session,
        Self::Handoff,
    ];

    /// The table's name. Plural, as Allium names its tables.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Block => "blocks",
            Self::Transaction => "transactions",
            Self::Log => "logs",
            Self::Decoded => "decoded_logs",
            Self::Contract => "contracts",
            Self::Reorg => "reorgs",
            Self::AcceptedBlock => "accepted_blocks",
            Self::Session => "sessions",
            Self::Handoff => "handoffs",
        }
    }

    /// Whether every store writes this table, whatever it is routed: the ledger a
    /// restart resumes from, the retractions it applied, the contracts decode restores,
    /// what each run decoded, and the contracts backfills handed it.
    #[must_use]
    pub const fn is_bookkeeping(self) -> bool {
        matches!(
            self,
            Self::Contract | Self::Reorg | Self::AcceptedBlock | Self::Session | Self::Handoff
        )
    }
}

impl std::fmt::Display for Table {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// Which table a row belongs to: a dataset table, or a decoded event's table by its
/// position among the [`Schema`]'s event tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TableId {
    /// A dataset table.
    Dataset(Table),
    /// A decoded event's table.
    Event(usize),
    /// A derived table.
    Derived(usize),
}

impl From<Table> for TableId {
    fn from(table: Table) -> Self {
        Self::Dataset(table)
    }
}

/// A secondary index: the columns it covers, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Index {
    /// The indexed columns.
    pub columns: Vec<Cow<'static, str>>,
}

/// One table a store creates and writes.
///
/// Every table ends with `chain` and `dedupe_key`, which together are its primary key: a
/// store upserts on them, so a replayed row updates rather than duplicates. Built with
/// [`TableDef::builder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDef {
    /// Which table this is; rows name it by the same id.
    pub id: TableId,
    /// The table's name.
    pub name: String,
    /// The columns, in order, ending with `chain` and `dedupe_key`.
    pub columns: Vec<Column>,
    /// The indexes a store builds beside the primary key.
    pub indexes: Vec<Index>,
    /// The column naming each row's block, which a reorg deletes by; `None` for a table
    /// whose rows belong to no block.
    pub block_hash: Option<Cow<'static, str>>,
    /// The column holding that block's number, which bounds a reorg's delete from below.
    pub block_number: Option<Cow<'static, str>>,
    /// Cached column index of `block_hash` for O(1) lookup.
    block_hash_col: Option<usize>,
    /// Cached column index of `block_number` for O(1) lookup.
    block_number_col: Option<usize>,
}

/// The primary key every table shares, in key order.
pub const PRIMARY_KEY: [&str; 2] = ["chain", "dedupe_key"];

/// `PostgreSQL`'s identifier limit, in bytes; a longer name is silently truncated.
pub(crate) const MAX_IDENTIFIER: usize = 63;

/// `name`, or, when it would pass [`MAX_IDENTIFIER`], `name` cut short with a hash of the
/// whole of it, so two long names never truncate to one.
pub(crate) fn fit_identifier(name: String) -> String {
    if name.len() <= MAX_IDENTIFIER {
        return name;
    }
    let hash = alloy_primitives::hex::encode(&alloy_primitives::keccak256(&name)[..4]);
    let mut end = MAX_IDENTIFIER - hash.len() - 1;
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}_{hash}", &name[..end])
}

impl TableDef {
    /// Starts the table `name`, identified as `id`.
    #[must_use]
    pub fn builder(id: TableId, name: impl Into<String>) -> TableBuilder {
        TableBuilder {
            def: Self {
                id,
                name: name.into(),
                columns: Vec::new(),
                indexes: Vec::new(),
                block_hash: None,
                block_number: None,
                block_hash_col: None,
                block_number_col: None,
            },
        }
    }

    /// The position of the column named `name`.
    #[must_use]
    pub fn position(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|column| column.name == name)
    }

    /// The position of the column named `name`, or the error naming it.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::UnknownColumn`] when the table has no such column.
    pub fn require(&self, name: &str) -> Result<usize, TableError> {
        self.position(name)
            .ok_or_else(|| TableError::UnknownColumn {
                table: self.name.clone(),
                column: name.to_owned(),
            })
    }
}

/// Why a table could not be declared or a row of it built.
#[derive(Debug, thiserror::Error)]
pub enum TableError {
    /// Two columns of one table share a name.
    #[error("{table}.{column} is declared twice")]
    DuplicateColumn {
        /// The table.
        table: String,
        /// The repeated name.
        column: String,
    },
    /// An index, the reorg column, or a statement names a column the table does not have.
    #[error("{table} has no {column} column")]
    UnknownColumn {
        /// The table.
        table: String,
        /// The missing column.
        column: String,
    },
    /// A column a reorg deletes by is nullable or of the wrong type.
    #[error("{table}.{column} names each row's block, so it must be a required {expected}")]
    BlockColumn {
        /// The table.
        table: String,
        /// The column.
        column: String,
        /// What the column must hold.
        expected: &'static str,
    },
    /// A table is already named this.
    #[error("a table is already named {table}")]
    DuplicateTable {
        /// The repeated name.
        table: String,
    },
    /// A table's name is longer than a `PostgreSQL` identifier, which would truncate it.
    #[error("{table} is longer than {MAX_IDENTIFIER} bytes")]
    LongName {
        /// The name.
        table: String,
    },
    /// A row's values do not line up with its table's columns: a decoded record carrying
    /// a different number of arguments than its event's table has columns.
    #[error("a {table} row has {found} values for {expected} columns")]
    Width {
        /// The table.
        table: String,
        /// The values the table's columns need, before the primary key.
        expected: usize,
        /// The values the row had.
        found: usize,
    },
    /// An event has no dataset table: a derived row belongs to its derivation's.
    #[error("a {kind} event has no dataset table")]
    NotADataset {
        /// The event's kind.
        kind: &'static str,
    },
    /// A decoded record names an event no event table holds: it was decoded against a
    /// different catalog than the schema was built from.
    #[error("no event table holds {protocol}.{contract}.{event}")]
    UnknownEvent {
        /// The record's protocol.
        protocol: String,
        /// The record's contract.
        contract: String,
        /// The record's event name.
        event: String,
    },
    /// A derived record names a table the schema does not have.
    #[error("no derived table is named {table}")]
    UnknownTable {
        /// The name the record gave.
        table: String,
    },
    /// A derived record's field does not fit its table's column: it is named differently,
    /// or holds a value the column's type cannot.
    #[error("{table}.{column}: {reason}")]
    Field {
        /// The table.
        table: String,
        /// The column.
        column: String,
        /// What did not fit.
        reason: &'static str,
    },
    /// A document value could not be rendered as JSON.
    #[error("render a {table} document: {source}")]
    Json {
        /// The table.
        table: String,
        /// `serde_json`'s reason.
        source: serde_json::Error,
    },
}

/// Declares a [`TableDef`] one property at a time.
#[derive(Debug)]
pub struct TableBuilder {
    def: TableDef,
}

impl TableBuilder {
    /// Adds a column.
    #[must_use]
    pub fn column(mut self, column: Column) -> Self {
        self.def.columns.push(column);
        self
    }

    /// Adds an index on `columns`.
    #[must_use]
    pub fn index<C: Clone + Into<Cow<'static, str>>>(mut self, columns: &[C]) -> Self {
        self.def.indexes.push(Index {
            columns: columns.iter().cloned().map(Into::into).collect(),
        });
        self
    }

    /// Names the columns holding each row's block hash and number. Indexes the number
    /// under `chain`, so a reader finds the newest block or the rows from a height on
    /// without scanning, and a reorg or rewind, which deletes only blocks from a height on,
    /// finds them there. The hash is not indexed: nothing reads by it but those deletes,
    /// and a random hash is the costliest key to keep, a write to a random page each row.
    #[must_use]
    pub fn reorg_by(mut self, hash: &'static str, number: &'static str) -> Self {
        self.def.block_hash = Some(hash.into());
        self.def.block_number = Some(number.into());
        self.index(&["chain", number])
    }

    /// Finishes the table, appending `chain` and `dedupe_key`.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::DuplicateColumn`] when a column name repeats,
    /// [`TableError::UnknownColumn`] when an index or the reorg column names a column the
    /// table does not have, and [`TableError::BlockColumn`] when a reorg column is
    /// nullable or of the wrong type.
    pub fn build(mut self) -> Result<TableDef, TableError> {
        for name in PRIMARY_KEY {
            self.def
                .columns
                .push(Column::new(name, ColumnType::Text, false));
        }
        let mut def = self.def;
        for (position, column) in def.columns.iter().enumerate() {
            if def.position(&column.name) != Some(position) {
                return Err(TableError::DuplicateColumn {
                    table: def.name.clone(),
                    column: column.name.to_string(),
                });
            }
        }
        for name in def.indexes.iter().flat_map(|index| &index.columns) {
            def.require(name)?;
        }
        if let Some(name) = def.block_hash.as_deref() {
            let index = def.require(name)?;
            let column = &def.columns[index];
            if column.kind != ColumnType::Text || column.nullable {
                return Err(TableError::BlockColumn {
                    table: def.name.clone(),
                    column: name.to_owned(),
                    expected: "text",
                });
            }
            def.block_hash_col = Some(index);
        }
        if let Some(name) = def.block_number.as_deref() {
            let index = def.require(name)?;
            let column = &def.columns[index];
            if column.kind != ColumnType::Uint || column.nullable {
                return Err(TableError::BlockColumn {
                    table: def.name.clone(),
                    column: name.to_owned(),
                    expected: "unsigned integer",
                });
            }
            def.block_number_col = Some(index);
        }
        Ok(def)
    }
}

/// One table's row: a value per column, in column order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    table: Arc<TableDef>,
    /// Every column's value, ending with `chain` and `dedupe_key` (`PRIMARY_KEY`).
    values: Vec<Value>,
}

impl Row {
    /// A row of `table` holding `values`, then the two primary-key columns.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Width`] when `values` does not fill every column before the
    /// primary key.
    fn new(
        table: &Arc<TableDef>,
        mut values: Vec<Value>,
        chain: &str,
        dedupe_key: String,
    ) -> Result<Self, TableError> {
        let expected = table.columns.len() - PRIMARY_KEY.len();
        if values.len() != expected {
            return Err(TableError::Width {
                table: table.name.clone(),
                expected,
                found: values.len(),
            });
        }
        values.extend([Value::Text(chain.to_owned()), Value::Text(dedupe_key)]);
        Ok(Self {
            table: Arc::clone(table),
            values,
        })
    }

    /// The table this row belongs to.
    #[must_use]
    pub fn table(&self) -> &TableDef {
        &self.table
    }

    /// The values, in column order.
    #[must_use]
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// The value in the named column, or `None` when the table has no such column.
    #[must_use]
    pub fn value(&self, column: &str) -> Option<&Value> {
        self.values.get(self.table.position(column)?)
    }

    /// The named column's text, or `None` when the table has no such column or it does
    /// not hold text.
    #[must_use]
    pub fn text(&self, column: &str) -> Option<&str> {
        match self.value(column)? {
            Value::Text(text) => Some(text),
            _ => None,
        }
    }

    /// The row's identity: the key a store deduplicates and upserts on.
    #[must_use]
    pub fn dedupe_key(&self) -> &str {
        match self.values.last() {
            Some(Value::Text(key)) => key,
            _ => "",
        }
    }

    /// The chain this row came from.
    #[must_use]
    pub fn chain(&self) -> &str {
        match self
            .values
            .len()
            .checked_sub(2)
            .and_then(|i| self.values.get(i))
        {
            Some(Value::Text(chain)) => chain,
            _ => "",
        }
    }

    /// The hash of the block this row belongs to; `None` for a table whose rows belong to
    /// no block. The builder holds that column to required text.
    #[must_use]
    pub fn block_hash(&self) -> Option<&str> {
        match self.values.get(self.table.block_hash_col?)? {
            Value::Text(text) => Some(text),
            _ => None,
        }
    }

    /// The height of the block this row belongs to; `None` for a table whose rows belong
    /// to no block. The builder holds that column to a required unsigned integer.
    #[must_use]
    pub fn block_number(&self) -> Option<u64> {
        match self.values.get(self.table.block_number_col?)? {
            Value::Uint(height) => Some(*height),
            _ => None,
        }
    }
}

/// The tables a store writes: the dataset tables, then one typed table per decoded event,
/// then one per derivation.
///
/// A run's schema holds every table. A store that is routed only some of them writes a
/// [`select`](Self::select)ion of it, which still knows every event's table — a decoded
/// record names its event whether or not the store writes it — but creates, checks, and
/// fills only its own.
#[derive(Debug, Clone)]
pub struct Schema {
    /// The dataset tables and how each reads its record.
    datasets: Arc<datasets::DatasetTables>,
    /// The tables written, dataset tables first.
    tables: Vec<Arc<TableDef>>,
    /// The ids of `tables`.
    written: HashSet<TableId>,
    /// Every event's table, written or not, indexed by `event_id` so lookups borrow
    /// `protocol` and `contract` with zero heap allocations.
    events: HashMap<B256, Vec<((String, String), Arc<TableDef>)>>,
    /// Total number of event tables added (for unique `TableId::Event` assignment).
    event_count: usize,
    /// Every derived table, written or not, by name.
    derived: HashMap<String, Arc<TableDef>>,
}

impl Schema {
    /// The dataset tables alone.
    ///
    /// # Errors
    ///
    /// Returns a [`TableError`] when a dataset table's declaration is inconsistent.
    pub fn new() -> Result<Self, TableError> {
        let datasets = datasets::DatasetTables::new()?;
        Ok(Self {
            tables: Table::ALL
                .iter()
                .map(|&table| Arc::clone(datasets.def(table)))
                .collect(),
            written: Table::ALL.iter().map(|&table| table.into()).collect(),
            datasets: Arc::new(datasets),
            events: HashMap::new(),
            event_count: 0,
            derived: HashMap::new(),
        })
    }

    /// The tables `keep` names, and the bookkeeping tables, which every store writes.
    #[must_use]
    pub fn select(&self, keep: &HashSet<TableId>) -> Self {
        let kept = |id: &TableId| {
            keep.contains(id) || matches!(id, TableId::Dataset(table) if table.is_bookkeeping())
        };
        let tables: Vec<Arc<TableDef>> = self
            .tables
            .iter()
            .filter(|def| kept(&def.id))
            .cloned()
            .collect();
        Self {
            datasets: Arc::clone(&self.datasets),
            written: tables.iter().map(|def| def.id).collect(),
            tables,
            events: self.events.clone(),
            event_count: self.event_count,
            derived: self.derived.clone(),
        }
    }

    /// Every table written, dataset tables first.
    #[must_use]
    pub fn tables(&self) -> &[Arc<TableDef>] {
        &self.tables
    }

    /// Whether the table `id` is written.
    #[must_use]
    pub fn writes(&self, id: TableId) -> bool {
        self.written.contains(&id)
    }

    /// The table for `(protocol, contract, event_id)`, without requiring a `Decoded`.
    #[must_use]
    pub(crate) fn event_table_by_parts(
        &self,
        protocol: &str,
        contract: &str,
        event_id: B256,
    ) -> Option<&Arc<TableDef>> {
        self.events
            .get(&event_id)?
            .iter()
            .find_map(|((p, c), def)| {
                (p.as_str() == protocol && c.as_str() == contract).then_some(def)
            })
    }

    /// The table a decoded record's event has, written or not; `None` when no table
    /// holds its event, which a record decoded against the same catalog never is.
    #[must_use]
    pub fn event_table(&self, decoded: &Decoded) -> Option<&Arc<TableDef>> {
        self.event_table_by_parts(&decoded.protocol, &decoded.contract, decoded.event_id)
    }

    /// Renders `event` into its table row(s) — including both the typed event table and
    /// `decoded_logs` for `Event::Decoded` — passing each row to `push`. When
    /// `filter_written` is `true`, only tables this schema writes are rendered.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::UnknownEvent`] / [`TableError::UnknownTable`] or a row-build
    /// error when the event does not fit its table.
    #[cfg(any(feature = "delta", feature = "duckdb", feature = "postgres"))]
    pub(crate) fn push_rows(
        &self,
        chain: &ChainId,
        event: &Event,
        filter_written: bool,
        mut push: impl FnMut(Row),
    ) -> Result<(), TableError> {
        match event {
            Event::Decoded(decoded) => {
                let event_table =
                    self.event_table(decoded)
                        .ok_or_else(|| TableError::UnknownEvent {
                            protocol: decoded.protocol.to_string(),
                            contract: decoded.contract.to_string(),
                            event: decoded.name.to_string(),
                        })?;
                if !filter_written || self.writes(event_table.id) {
                    push(Self::event_row_for(event_table, chain, decoded)?);
                }
                if !filter_written || self.writes(Table::Decoded.into()) {
                    push(self.row(chain, event)?);
                }
            }
            Event::Derived(derived) => {
                let table =
                    self.derived_table(&derived.table)
                        .ok_or_else(|| TableError::UnknownTable {
                            table: derived.table.to_string(),
                        })?;
                if !filter_written || self.writes(table.id) {
                    push(Self::derived_row_for(table, chain, derived)?);
                }
            }
            other => {
                let (table, _) = self.tables_for(other)?;
                if !filter_written || self.writes(table) {
                    push(self.row(chain, other)?);
                }
            }
        }
        Ok(())
    }

    /// The tables `event`'s rows go to, written or not: its own table, and for a decoded
    /// record, its event's typed table beside `decoded_logs`. What the router hands each
    /// store and what a store buffers are both decided here, so they cannot disagree.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::UnknownEvent`] for a decoded record no event table holds, and
    /// [`TableError::UnknownTable`] for a derived record no derived table is named for.
    pub fn tables_for(&self, event: &Event) -> Result<(TableId, Option<TableId>), TableError> {
        Ok(match event {
            Event::Block(_) => (Table::Block.into(), None),
            Event::Transaction(_) => (Table::Transaction.into(), None),
            Event::Log(_) => (Table::Log.into(), None),
            Event::Decoded(decoded) => {
                let table = self
                    .event_table(decoded)
                    .ok_or_else(|| TableError::UnknownEvent {
                        protocol: decoded.protocol.to_string(),
                        contract: decoded.contract.to_string(),
                        event: decoded.name.to_string(),
                    })?;
                (Table::Decoded.into(), Some(table.id))
            }
            Event::Derived(derived) => {
                let table =
                    self.derived_table(&derived.table)
                        .ok_or_else(|| TableError::UnknownTable {
                            table: derived.table.to_string(),
                        })?;
                (table.id, None)
            }
            Event::Contract(_) => (Table::Contract.into(), None),
            Event::Handoff(_) => (Table::Handoff.into(), None),
            Event::Reorg(_) => (Table::Reorg.into(), None),
            Event::AcceptedBlock(_) => (Table::AcceptedBlock.into(), None),
        })
    }

    /// A dataset table's definition.
    #[must_use]
    pub fn dataset(&self, table: Table) -> &Arc<TableDef> {
        self.datasets.def(table)
    }

    /// Every event definition this schema decodes, sorted.
    #[must_use]
    pub fn decoded_events(&self) -> Vec<SessionEvent> {
        let mut events: Vec<SessionEvent> = self
            .events
            .iter()
            .flat_map(|(event_id, entries)| {
                entries
                    .iter()
                    .map(|((protocol, contract), def)| SessionEvent {
                        protocol: protocol.clone(),
                        contract: contract.clone(),
                        event_id: *event_id,
                        table: def.name.clone(),
                    })
            })
            .collect();
        events.sort();
        events
    }

    /// The session a store starts by writing `block` with this schema.
    #[must_use]
    pub fn session(&self, block: &BlockMeta) -> Session {
        Session {
            block_number: block.height,
            block_hash: block.hash,
            block_timestamp: block.timestamp,
            events: self.decoded_events(),
        }
    }

    /// A session's row in `sessions`.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Json`] when the event list does not render.
    pub fn session_row(&self, chain: &ChainId, session: &Session) -> Result<Row, TableError> {
        self.datasets.session_row(chain, session)
    }

    /// An event's row in its dataset table, or a derived record's in its derived table.
    ///
    /// Every event is a row, a control signal included, so a store has no variant to
    /// handle and no event that is silently dropped.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Json`] when a document field does not render, and for a
    /// derived record the errors of [`derived_row`](Self::derived_row).
    pub fn row(&self, chain: &ChainId, event: &Event) -> Result<Row, TableError> {
        match event {
            Event::Derived(derived) => self.derived_row(chain, derived),
            _ => self.datasets.row(chain, event),
        }
    }
}
