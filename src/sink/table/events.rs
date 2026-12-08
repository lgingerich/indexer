//! The tables anchored to one log: each decoded event's, generated from its ABI at startup,
//! and each derivation's, declared beside them.
//!
//! Both have the log's columns, then their own, then the block's columns. An event's own
//! columns are one per argument in ABI order. A derivation's are its transaction's sender
//! and recipient, `transaction_from_address` and `transaction_to_address`, then the ones
//! it declares:
//!
//! ```text
//! uniswap_v3_pool_swap
//!   address, transaction_hash, transaction_index, log_index,
//!   sender, recipient, amount0, amount1, sqrt_price_x96, liquidity, tick,
//!   block_number, block_hash, block_timestamp, chain, dedupe_key
//! ```
//!
//! An argument's column is its name in `snake_case`; an unnamed argument is `arg{n}`, and
//! a name that repeats an earlier column gets `_{n}` appended, and one too long for
//! `PostgreSQL` is shortened with a hash. A row's key is the record's own `dedupe_key`.
//!
//! A derived record's fields must name its table's columns in order and hold values of
//! their types. A derivation is code in this crate, so a field that does not fit is a bug
//! in it, and building the row fails rather than storing a null or a clipped integer.

use std::borrow::Cow;
use std::sync::Arc;

use alloy_primitives::{Address, B256, TxHash};

use crate::wire::datasets::evm::{Decoded, DecodedArg, Derived};
use crate::wire::envelope::ChainId;
use crate::wire::typed::{AbiType, TypedValue};

use super::{
    Column, ColumnType, MAX_IDENTIFIER, PRIMARY_KEY, Row, Schema, TableDef, TableError, TableId,
    Value, fit_identifier,
};

/// The columns before an event's arguments or a derivation's own.
const LEADING: [(&str, ColumnType); 4] = [
    ("address", ColumnType::Text),
    ("transaction_hash", ColumnType::Text),
    ("transaction_index", ColumnType::Uint),
    ("log_index", ColumnType::Uint),
];

/// A derived table's first own columns: the transaction's sender and recipient, null when
/// the transaction was not fetched, and the recipient also for a contract deployment.
const TRANSACTION: [(&str, ColumnType); 2] = [
    ("transaction_from_address", ColumnType::Text),
    ("transaction_to_address", ColumnType::Text),
];

/// The columns after an event's arguments or a derivation's own, before the primary key.
const TRAILING: [(&str, ColumnType); 3] = [
    ("block_number", ColumnType::Uint),
    ("block_hash", ColumnType::Text),
    ("block_timestamp", ColumnType::Timestamp),
];

impl Schema {
    /// Adds the table for one event, whose arguments are `params` in ABI order with their
    /// ABI names, indexed on `indexes`, each its columns in order.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::DuplicateTable`], adding nothing, when a table is already
    /// named `name`, [`TableError::UnknownColumn`] when an index names a column the table
    /// does not have, and another [`TableError`] when the generated table is inconsistent.
    pub fn add_event(
        &mut self,
        (protocol, contract, event_id): (&str, &str, B256),
        name: String,
        params: Vec<Column>,
        indexes: &[Vec<String>],
    ) -> Result<(), TableError> {
        let reserved: Vec<&str> = LEADING
            .iter()
            .chain(&TRAILING)
            .map(|(column, _)| *column)
            .chain(PRIMARY_KEY)
            .collect();
        let mut names: Vec<String> = Vec::with_capacity(params.len());
        for (position, param) in params.iter().enumerate() {
            let mut column = snake_case(&param.name);
            if column.is_empty() {
                column = format!("arg{position}");
            }
            if reserved.contains(&column.as_str()) || names.contains(&column) {
                column = format!("{column}_{position}");
            }
            names.push(fit_identifier(column));
        }
        let own = names
            .into_iter()
            .zip(params)
            .map(|(column, param)| Column::new(column, param.kind, param.nullable));
        let table = self.add_log_table(TableId::Event(self.event_count), name, own, indexes)?;
        self.event_count += 1;
        let bucket = self.events.entry(event_id).or_default();
        if let Some(existing) = bucket
            .iter_mut()
            .find(|((p, c), _)| p == protocol && c == contract)
        {
            existing.1 = table;
        } else {
            bucket.push(((protocol.to_owned(), contract.to_owned()), table));
        }
        Ok(())
    }

    /// Adds the derived table `name`: the transaction's sender and recipient, then
    /// `columns`, in order and all required.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::DuplicateTable`], adding nothing, when a table is already
    /// named `name`, [`TableError::LongName`] when `name` would not fit a `PostgreSQL`
    /// identifier, [`TableError::DuplicateColumn`] when a column repeats one of the
    /// log's, the block's, or the key's, and [`TableError::UnknownColumn`] when one of
    /// `indexes`, each its columns in order, names a column the table does not have.
    pub fn add_derived(
        &mut self,
        name: &str,
        columns: &[(&'static str, ColumnType)],
        indexes: &[&[&'static str]],
    ) -> Result<TableId, TableError> {
        let id = TableId::Derived(self.derived.len());
        let own = TRANSACTION
            .iter()
            .map(|&(column, kind)| Column::new(column, kind, true))
            .chain(
                columns
                    .iter()
                    .map(|&(column, kind)| Column::new(column, kind, false)),
            );
        let table = self.add_log_table(id, name.to_owned(), own, indexes)?;
        self.derived.insert(name.to_owned(), table);
        Ok(id)
    }

    /// Adds a table anchored to one log, written: the log's columns, `own`, then the
    /// block's, reorged by the block, and indexed on `indexes` beside the block.
    fn add_log_table<C: Clone + Into<Cow<'static, str>>, I: AsRef<[C]>>(
        &mut self,
        id: TableId,
        name: String,
        own: impl IntoIterator<Item = Column>,
        indexes: &[I],
    ) -> Result<Arc<TableDef>, TableError> {
        if self.tables.iter().any(|table| table.name == name) {
            return Err(TableError::DuplicateTable { table: name });
        }
        if name.len() > MAX_IDENTIFIER {
            return Err(TableError::LongName { table: name });
        }
        let required = |(column, kind)| Column::new(column, kind, false);
        let mut table = TableDef::builder(id, name);
        for column in LEADING
            .into_iter()
            .map(required)
            .chain(own)
            .chain(TRAILING.into_iter().map(required))
        {
            table = table.column(column);
        }
        let table = indexes.iter().fold(
            table.reorg_by("block_hash", "block_number"),
            |table, columns| table.index(columns.as_ref()),
        );
        let table = Arc::new(table.build()?);
        self.written.insert(id);
        self.tables.push(Arc::clone(&table));
        Ok(table)
    }

    /// The derived table named `name`, written or not.
    #[must_use]
    pub fn derived_table(&self, name: &str) -> Option<&Arc<TableDef>> {
        self.derived.get(name)
    }

    /// A decoded record's row in its event's table, whether or not that table is
    /// written, or `None` when no table holds its event — which a record decoded against
    /// the same catalog never is.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Width`] when the record's arguments do not fill its table, and
    /// [`TableError::Json`] when an argument's document does not render.
    pub fn event_row(&self, chain: &ChainId, decoded: &Decoded) -> Result<Option<Row>, TableError> {
        let Some(table) = self.event_table(decoded) else {
            return Ok(None);
        };
        Self::event_row_for(table, chain, decoded).map(Some)
    }

    /// Renders `decoded` into `table` directly without repeating the event table lookup.
    pub(crate) fn event_row_for(
        table: &Arc<TableDef>,
        chain: &ChainId,
        decoded: &Decoded,
    ) -> Result<Row, TableError> {
        let mut values = Vec::with_capacity(table.columns.len());
        push_log_values(
            &mut values,
            decoded.address,
            decoded.transaction_hash,
            decoded.transaction_index,
            decoded.log_index,
        );
        let arg_cols = table.columns.iter().skip(LEADING.len());
        let sorted = |args: &[DecodedArg]| {
            args.windows(2)
                .all(|pair| pair[0].position <= pair[1].position)
        };
        if sorted(&decoded.indexed) && sorted(&decoded.body) {
            let (mut i, mut b) = (0, 0);
            for column in arg_cols {
                let argument = match (decoded.indexed.get(i), decoded.body.get(b)) {
                    (Some(idx), Some(bod)) if idx.position <= bod.position => {
                        i += 1;
                        idx
                    }
                    (_, Some(bod)) => {
                        b += 1;
                        bod
                    }
                    (Some(idx), None) => {
                        i += 1;
                        idx
                    }
                    (None, None) => break,
                };
                values.push(
                    cell(column.kind, argument).map_err(|source| TableError::Json {
                        table: table.name.clone(),
                        source,
                    })?,
                );
            }
        } else {
            let mut arguments: Vec<&DecodedArg> =
                decoded.indexed.iter().chain(&decoded.body).collect();
            arguments.sort_by_key(|argument| argument.position);
            for (argument, column) in arguments.iter().zip(arg_cols) {
                values.push(
                    cell(column.kind, argument).map_err(|source| TableError::Json {
                        table: table.name.clone(),
                        source,
                    })?,
                );
            }
        }
        values.extend(block_values(
            decoded.block_number,
            decoded.block_hash,
            decoded.block_timestamp,
        ));
        Row::new(table, values, chain.as_str(), decoded.dedupe_key())
    }

    /// A derived record's row in its table, whether or not that table is written.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::UnknownTable`] when no derived table has the record's name,
    /// [`TableError::Field`] when a field is named other than its column or holds a value
    /// the column's type cannot, and [`TableError::Width`] when the record has fewer
    /// fields than the table has columns. A surplus field lands on a block column and is
    /// refused by name.
    pub fn derived_row(&self, chain: &ChainId, derived: &Derived) -> Result<Row, TableError> {
        let table = self
            .derived_table(&derived.table)
            .ok_or_else(|| TableError::UnknownTable {
                table: derived.table.to_string(),
            })?;
        Self::derived_row_for(table, chain, derived)
    }

    /// Renders `derived` into `table` directly without repeating the derived table lookup.
    pub(crate) fn derived_row_for(
        table: &Arc<TableDef>,
        chain: &ChainId,
        derived: &Derived,
    ) -> Result<Row, TableError> {
        let mut values = Vec::with_capacity(table.columns.len());
        push_log_values(
            &mut values,
            derived.address,
            derived.transaction_hash,
            derived.transaction_index,
            derived.log_index,
        );
        values.extend(
            [
                derived.transaction_from_address,
                derived.transaction_to_address,
            ]
            .map(|address| address.map_or(Value::Null, hex)),
        );
        for (field, column) in derived
            .fields
            .iter()
            .zip(table.columns.iter().skip(LEADING.len() + TRANSACTION.len()))
        {
            let misfit = |reason| TableError::Field {
                table: table.name.clone(),
                column: column.name.to_string(),
                reason,
            };
            if field.name != column.name {
                return Err(misfit("the record names another column here"));
            }
            values.push(exact(column.kind, &field.value).ok_or_else(|| {
                misfit("the record's value is not of the column's type, or does not fit it")
            })?);
        }
        values.extend(block_values(
            derived.block_number,
            derived.block_hash,
            derived.block_timestamp,
        ));
        Row::new(table, values, chain.as_str(), derived.dedupe_key())
    }
}

/// Pushes the log's values, which lead every log-anchored row, into `values`.
fn push_log_values(
    values: &mut Vec<Value>,
    address: Address,
    transaction_hash: TxHash,
    transaction_index: u64,
    log_index: u64,
) {
    values.extend([
        hex(address),
        hex(transaction_hash),
        Value::Uint(transaction_index),
        Value::Uint(log_index),
    ]);
}

/// The block's values, which follow a log-anchored row's own.
fn block_values(number: u64, hash: B256, timestamp: u64) -> [Value; 3] {
    [Value::Uint(number), hex(hash), Value::Timestamp(timestamp)]
}

/// A derived value in its column's type, or `None` when it is of another type or does not
/// fit the column, which [`scalar`] would store as null.
///
/// The fit is checked on the value, not on its `bits` label: a derivation labels widths by
/// hand, so a label is a claim this does not take on trust.
fn exact(kind: ColumnType, value: &TypedValue) -> Option<Value> {
    match (kind, value) {
        (ColumnType::Uint, TypedValue::Uint { value, .. }) => {
            u64::try_from(*value).ok().map(Value::Uint)
        }
        (ColumnType::Int, TypedValue::Int { value, .. }) => {
            i64::try_from(*value).ok().map(Value::Int)
        }
        _ => Some(scalar(kind, value)).filter(|value| *value != Value::Null),
    }
}

/// `sqrtPriceX96` as `sqrt_price_x96`: words split at a lower-to-upper change and before
/// the last capital of a run, lowercased, with leading underscores dropped and anything
/// but letters and digits replaced by `_`.
#[must_use]
pub fn snake_case(name: &str) -> String {
    let chars: Vec<char> = name.trim_start_matches('_').chars().collect();
    let mut out = String::with_capacity(chars.len() + 4);
    for (index, &c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() && index > 0 {
            let previous = chars[index - 1];
            let next_is_lower = chars.get(index + 1).is_some_and(char::is_ascii_lowercase);
            if previous.is_ascii_lowercase()
                || previous.is_ascii_digit()
                || (previous.is_ascii_uppercase() && next_is_lower)
            {
                out.push('_');
            }
        }
        out.push(if c.is_ascii_alphanumeric() {
            c.to_ascii_lowercase()
        } else {
            '_'
        });
    }
    out
}

/// One decoded argument's cell, in the column type its table declares.
///
/// A scalar is the cell [`scalar`] renders, and an array of scalars is a list of them. A
/// tuple, or an array holding tuples or arrays, is a document in Allium's decoded `params`
/// form (see [`Params`]) rather than the raw ABI form the `decoded_logs` table keeps.
fn cell(kind: ColumnType, argument: &DecodedArg) -> Result<Value, serde_json::Error> {
    Ok(match (kind, &argument.value) {
        (
            ColumnType::List(element),
            TypedValue::Array { value } | TypedValue::FixedArray { value, .. },
        ) => Value::List(value.iter().map(|value| scalar(*element, value)).collect()),
        (ColumnType::Document, value) => Value::json(&Params {
            value,
            abi_type: &argument.abi_type,
        })?,
        (kind, value) => scalar(kind, value),
    })
}

/// One decoded scalar, in the column type its table declares.
///
/// The decoder has already checked each value against its declared width, and the catalog
/// gives only a `uint64` or narrower a [`Value::Uint`] column and only an `int64` or
/// narrower a [`Value::Int`] one, so a decoded argument always fits. A value that does not
/// is null rather than clipped or a panic; for a derived value, which has no such check,
/// [`exact`] refuses it first. A `string` that is not text is null; the raw log keeps its
/// bytes.
fn scalar(kind: ColumnType, value: &TypedValue) -> Value {
    match (kind, value) {
        (ColumnType::Uint, TypedValue::Uint { value, .. }) => {
            u64::try_from(*value).map_or(Value::Null, Value::Uint)
        }
        (ColumnType::Int, TypedValue::Int { value, .. }) => {
            i64::try_from(*value).map_or(Value::Null, Value::Int)
        }
        (ColumnType::BigInt, TypedValue::Uint { value, .. }) => Value::unsigned(*value),
        (ColumnType::BigInt, TypedValue::Int { value, .. }) => Value::BigInt {
            negative: value.is_negative(),
            magnitude: value.unsigned_abs(),
        },
        (ColumnType::Bool, TypedValue::Bool { value }) => Value::Bool(*value),
        (ColumnType::Text, TypedValue::Address { value }) => hex(value),
        (ColumnType::Text, TypedValue::IndexedHash { value }) => hex(value),
        (ColumnType::Text, TypedValue::Function { value }) => hex(value),
        (ColumnType::Text, TypedValue::FixedBytes { value, .. } | TypedValue::Bytes { value }) => {
            hex(value)
        }
        (ColumnType::Text, TypedValue::String { text, .. }) => text
            .as_ref()
            .map_or(Value::Null, |text| Value::Text(text.clone())),
        _ => Value::Null,
    }
}

/// A hash, address, or bytes as the node's lowercase `0x` hex.
fn hex(value: impl std::fmt::LowerHex) -> Value {
    Value::Text(format!("{value:#x}"))
}

/// A composite decoded argument as Allium renders decoded `params`: a tuple is an object
/// keyed by its components' ABI names, an array is a list, every integer is a decimal
/// string, and an address or bytes is `0x` hex. A string that is not text is `null`.
///
/// Decimal strings rather than JSON numbers, as Allium has them, so a consumer that parses
/// JSON numbers as doubles cannot round a `uint256`. An unnamed component is keyed
/// `arg{n}`, as an unnamed argument's column is.
struct Params<'a> {
    value: &'a TypedValue,
    /// The value's declared type. An array's elements share it, since a tuple array's
    /// type carries its element tuple's components.
    abi_type: &'a AbiType,
}

impl serde::Serialize for Params<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap as _, SerializeSeq as _};

        match self.value {
            TypedValue::Bool { value } => serializer.serialize_bool(*value),
            TypedValue::Uint { value, .. } => serializer.collect_str(value),
            TypedValue::Int { value, .. } => serializer.collect_str(value),
            TypedValue::Address { value } => serializer.collect_str(&format_args!("{value:#x}")),
            TypedValue::IndexedHash { value } => {
                serializer.collect_str(&format_args!("{value:#x}"))
            }
            TypedValue::Function { value } => serializer.collect_str(&format_args!("{value:#x}")),
            TypedValue::FixedBytes { value, .. } | TypedValue::Bytes { value } => {
                serializer.collect_str(&format_args!("{value:#x}"))
            }
            TypedValue::String { text, .. } => match text {
                Some(text) => serializer.serialize_str(text),
                None => serializer.serialize_none(),
            },
            TypedValue::Array { value } | TypedValue::FixedArray { value, .. } => {
                let mut list = serializer.serialize_seq(Some(value.len()))?;
                for element in value {
                    list.serialize_element(&Params {
                        value: element,
                        abi_type: self.abi_type,
                    })?;
                }
                list.end()
            }
            TypedValue::Tuple { value } => {
                let mut object = serializer.serialize_map(Some(value.len()))?;
                for (position, (component, declared)) in
                    value.iter().zip(&self.abi_type.components).enumerate()
                {
                    if declared.name.is_empty() {
                        object.serialize_key(&format_args!("arg{position}"))?;
                    } else {
                        object.serialize_key(&declared.name)?;
                    }
                    object.serialize_value(&Params {
                        value: component,
                        abi_type: &declared.abi_type,
                    })?;
                }
                object.end()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use alloy_primitives::{Address, B256, Bytes, I256, TxHash, U256};

    use crate::decode::param::abi_type;
    use crate::sink::table::{
        Column, ColumnType, MAX_IDENTIFIER, Schema, TableError, TableId, Value,
    };
    use crate::wire::datasets::evm::{Decoded, DecodedArg, Derived, DerivedField};
    use crate::wire::envelope::ChainId;
    use crate::wire::typed::{AbiType, TypedValue};

    fn hash(byte: u8) -> B256 {
        B256::from([byte; 32])
    }

    fn chain() -> ChainId {
        ChainId::new("ethereum")
    }

    /// A decoded record with no arguments, for a test to fill in.
    fn decoded() -> Decoded {
        Decoded {
            event_id: hash(0x08),
            name: "E".into(),
            address: Address::from([0xd0; 20]),
            protocol: "p".into(),
            contract: "C".into(),
            selector: hash(0x07),
            signature: "E()".into(),
            anonymous: false,
            transaction_hash: TxHash::from([0x11; 32]),
            transaction_index: 3,
            log_index: 7,
            indexed: Vec::new(),
            body: Vec::new(),
            block_number: 100,
            block_hash: hash(0x01),
            block_timestamp: 1_700_000_000,
        }
    }

    fn arg(position: usize, name: &str, value: TypedValue) -> DecodedArg {
        DecodedArg {
            position,
            name: name.into(),
            abi_type: std::sync::Arc::new(AbiType {
                kind: String::new(),
                components: Vec::new(),
            }),
            value,
        }
    }

    /// Argument 5, `ids`: an `int24[2]` holding `[-1, 7]`.
    fn ids() -> DecodedArg {
        arg(
            5,
            "ids",
            TypedValue::FixedArray {
                value: vec![
                    TypedValue::Int {
                        value: I256::MINUS_ONE,
                        bits: 24,
                    },
                    TypedValue::Int {
                        value: I256::try_from(7).expect("fits"),
                        bits: 24,
                    },
                ],
                size: 2,
            },
        )
    }

    /// Argument 6, `legs`: a `(int256 delta, address, (bool flag, bytes data, string
    /// text) inner)[]` holding one tuple, whose string is not text.
    fn legs() -> DecodedArg {
        let param: alloy_json_abi::EventParam = serde_json::from_str(
            r#"{"name":"legs","type":"tuple[]","indexed":false,"components":[
                {"name":"delta","type":"int256"},
                {"name":"","type":"address"},
                {"name":"inner","type":"tuple","components":[
                    {"name":"flag","type":"bool"},
                    {"name":"data","type":"bytes"},
                    {"name":"text","type":"string"}
                ]}
            ]}"#,
        )
        .expect("the ABI parses");
        DecodedArg {
            position: 6,
            name: param.name.as_str().into(),
            abi_type: std::sync::Arc::new(abi_type(&param.ty, &param.components)),
            value: TypedValue::Array {
                value: vec![TypedValue::Tuple {
                    value: vec![
                        TypedValue::Int {
                            value: I256::MINUS_ONE,
                            bits: 256,
                        },
                        TypedValue::Address {
                            value: Address::repeat_byte(1),
                        },
                        TypedValue::Tuple {
                            value: vec![
                                TypedValue::Bool { value: true },
                                TypedValue::Bytes {
                                    value: Bytes::from_static(&[0xff]),
                                },
                                TypedValue::String {
                                    value: Bytes::from_static(&[0xff]),
                                    text: None,
                                },
                            ],
                        },
                    ],
                }],
            },
        }
    }

    /// A schema with one event table, `p_c_e`, for event `0x09…` of contract `p.C`.
    fn event_schema() -> Schema {
        let column = |name: &str, kind| Column::new(name.to_owned(), kind, false);
        let mut schema = Schema::new().expect("the dataset tables");
        schema
            .add_event(
                ("p", "C", hash(0x09)),
                "p_c_e".to_owned(),
                vec![
                    column("amount", ColumnType::BigInt),
                    column("tick", ColumnType::Int),
                    column("", ColumnType::Uint),
                    column("blockHash", ColumnType::Text),
                    Column::new("note", ColumnType::Text, true),
                    column("ids", ColumnType::list(ColumnType::Int).expect("a scalar")),
                    column("legs", ColumnType::Document),
                ],
                &[],
            )
            .expect("a new table");
        schema
    }

    /// An event's table gets a column per argument named from the ABI: unnamed ones by
    /// position, and one repeating a log column with its position appended. A name is
    /// taken once.
    #[test]
    fn an_event_table_names_a_column_per_argument() {
        let mut schema = event_schema();
        let table = schema.tables().last().expect("the event table");
        let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_ref()).collect();
        assert_eq!(
            names[4..11],
            [
                "amount",
                "tick",
                "arg2",
                "block_hash_3",
                "note",
                "ids",
                "legs"
            ]
        );
        assert!(matches!(
            schema.add_event(("p", "C", hash(0x0a)), "p_c_e".to_owned(), Vec::new(), &[]),
            Err(TableError::DuplicateTable { table: duplicate }) if duplicate == "p_c_e"
        ));
    }

    /// Long argument names sharing a prefix get distinct columns within the limit.
    #[test]
    fn long_argument_names_fit_the_identifier_limit_and_stay_distinct() {
        let long = "x".repeat(70);
        let mut schema = Schema::new().expect("the dataset tables");
        schema
            .add_event(
                ("p", "C", hash(0x09)),
                "p_c_long".to_owned(),
                [format!("{long}a"), format!("{long}b")]
                    .into_iter()
                    .map(|name| Column::new(name, ColumnType::Uint, false))
                    .collect(),
                &[],
            )
            .expect("a new table");
        let table = schema.tables().last().expect("the event table");
        let (first, second) = (&table.columns[4].name, &table.columns[5].name);
        assert_eq!(
            (first.len(), second.len()),
            (MAX_IDENTIFIER, MAX_IDENTIFIER),
            "{first}, {second}"
        );
        assert_ne!(first, second);
    }

    /// A decoded record fills its event's table: wide integers exact with their sign, a
    /// string that is not storable text as null, an array of scalars as a typed list, and
    /// an array of tuples as one document in Allium's `params` form.
    #[test]
    fn a_decoded_record_fills_its_event_table() {
        let schema = event_schema();
        let id = hash(0x09);
        let decoded = Decoded {
            event_id: id,
            protocol: "p".into(),
            contract: "C".into(),
            indexed: vec![arg(
                3,
                "blockHash",
                TypedValue::IndexedHash { value: hash(0x07) },
            )],
            body: vec![
                arg(
                    0,
                    "amount",
                    TypedValue::Int {
                        value: I256::MIN,
                        bits: 256,
                    },
                ),
                arg(
                    1,
                    "tick",
                    TypedValue::Int {
                        value: I256::try_from(-197_317).expect("fits"),
                        bits: 24,
                    },
                ),
                arg(
                    2,
                    "",
                    TypedValue::Uint {
                        value: U256::from(3000),
                        bits: 24,
                    },
                ),
                arg(
                    4,
                    "note",
                    TypedValue::String {
                        value: Bytes::from_static(b"a\0b"),
                        text: None,
                    },
                ),
                ids(),
                legs(),
            ],
            ..decoded()
        };
        let row = schema
            .event_row(&chain(), &decoded)
            .expect("a row")
            .expect("the event has a table");
        assert_eq!(row.table().id, TableId::Event(0));
        assert_eq!(row.dedupe_key(), decoded.dedupe_key());
        assert_eq!(
            row.value("amount"),
            Some(&Value::BigInt {
                negative: true,
                magnitude: I256::MIN.unsigned_abs(),
            })
        );
        assert_eq!(row.value("tick"), Some(&Value::Int(-197_317)));
        assert_eq!(row.value("arg2"), Some(&Value::Uint(3000)));
        assert_eq!(
            row.text("block_hash_3"),
            Some(format!("{:#x}", hash(0x07)).as_str())
        );
        assert_eq!(
            row.value("note"),
            Some(&Value::Null),
            "a string that is not text is null"
        );
        assert_eq!(
            row.value("ids"),
            Some(&Value::List(vec![Value::Int(-1), Value::Int(7)]))
        );
        assert_eq!(
            row.value("legs"),
            Some(&Value::Document(
                r#"[{"delta":"-1","arg1":"0x0101010101010101010101010101010101010101","inner":{"flag":true,"data":"0xff","text":null}}]"#
                    .to_owned()
            )),
            "keys in ABI order, unnamed by position, integers as decimal strings"
        );
        assert_eq!(
            row.text("block_hash"),
            Some(format!("{:#x}", decoded.block_hash).as_str())
        );

        let other = Decoded {
            contract: "Other".into(),
            ..decoded
        };
        assert!(
            schema
                .event_row(&chain(), &other)
                .expect("no row to build")
                .is_none()
        );
    }

    /// A derived table's own columns: `p_rows`.
    const COLUMNS: [(&str, ColumnType); 3] = [
        ("amount", ColumnType::BigInt),
        ("bin", ColumnType::Int),
        ("buy", ColumnType::Bool),
    ];

    fn derived_schema() -> Schema {
        let mut schema = Schema::new().expect("the dataset tables");
        let id = schema
            .add_derived("p_rows", &COLUMNS, &[])
            .expect("a new table");
        assert_eq!(id, TableId::Derived(0));
        schema
    }

    fn field(name: &str, value: TypedValue) -> DerivedField {
        DerivedField {
            name: name.to_owned().into(),
            value,
        }
    }

    fn derived(fields: Vec<DerivedField>) -> Derived {
        Derived {
            table: "p_rows".into(),
            address: Address::from([0xd0; 20]),
            transaction_hash: TxHash::from([0x11; 32]),
            transaction_index: 3,
            log_index: 7,
            row: 0,
            transaction_from_address: Some(Address::repeat_byte(0xf0)),
            transaction_to_address: None,
            fields,
            block_number: 100,
            block_hash: hash(0x01),
            block_timestamp: 1_700_000_000,
        }
    }

    fn fields() -> Vec<DerivedField> {
        vec![
            field(
                "amount",
                TypedValue::Int {
                    value: I256::MINUS_ONE,
                    bits: 128,
                },
            ),
            field(
                "bin",
                TypedValue::Int {
                    value: I256::try_from(-2).expect("fits"),
                    bits: 16,
                },
            ),
            field("buy", TypedValue::Bool { value: true }),
        ]
    }

    /// A derived table reorgs by its rows' block, which is what retracts them, and a name
    /// too long for an identifier is refused rather than truncated by the store; one that
    /// just fits is taken.
    #[test]
    fn a_derived_table_reorgs_by_block_and_fits_an_identifier() {
        let mut schema = derived_schema();
        let table = schema.derived_table("p_rows").expect("declared");
        assert_eq!(table.block_hash.as_deref(), Some("block_hash"));
        assert_eq!(table.block_number.as_deref(), Some("block_number"));
        let long = "p".repeat(MAX_IDENTIFIER + 1);
        assert!(matches!(
            schema.add_derived(&long, &COLUMNS, &[]),
            Err(TableError::LongName { table: refused }) if refused == long
        ));
        assert_eq!(
            schema
                .add_derived(&"p".repeat(MAX_IDENTIFIER), &COLUMNS, &[])
                .expect("a name at the limit"),
            TableId::Derived(1)
        );
    }

    /// A record fills its table, keyed by its log and table.
    #[test]
    fn a_derived_record_fills_its_table() {
        let schema = derived_schema();
        let record = derived(fields());
        let row = schema
            .derived_row(&ChainId::new("base"), &record)
            .expect("a row");
        assert_eq!(row.table().id, TableId::Derived(0));
        assert_eq!(row.dedupe_key(), record.dedupe_key());
        assert_eq!(
            row.value("amount"),
            Some(&Value::BigInt {
                negative: true,
                magnitude: U256::ONE,
            })
        );
        assert_eq!(row.value("bin"), Some(&Value::Int(-2)));
        assert_eq!(row.value("buy"), Some(&Value::Bool(true)));
        assert_eq!(row.block_number(), Some(100));
        assert_eq!(
            row.text("address"),
            Some(format!("{:#x}", record.address).as_str())
        );
        assert_eq!(
            row.text("transaction_from_address"),
            Some(format!("{:#x}", Address::repeat_byte(0xf0)).as_str())
        );
        assert_eq!(
            row.value("transaction_to_address"),
            Some(&Value::Null),
            "a contract creation has no recipient"
        );
    }

    /// A derived integer is checked against its column by its value, whatever width its
    /// label claims: one that fits is stored even under a wide label, and one that does
    /// not is refused, not clipped or a panic, even under a narrow one.
    #[test]
    fn a_derived_integer_fits_its_column_by_value_not_label() {
        let mut schema = Schema::new().expect("the dataset tables");
        schema
            .add_derived(
                "p_ints",
                &[("small", ColumnType::Uint), ("signed", ColumnType::Int)],
                &[],
            )
            .expect("a new table");
        let record = |small: U256, signed: I256| Derived {
            table: "p_ints".into(),
            ..derived(vec![
                field(
                    "small",
                    TypedValue::Uint {
                        value: small,
                        bits: 8,
                    },
                ),
                field(
                    "signed",
                    TypedValue::Int {
                        value: signed,
                        bits: 256,
                    },
                ),
            ])
        };
        let row = schema
            .derived_row(&chain(), &record(U256::from(u64::MAX), I256::MINUS_ONE))
            .expect("values that fit");
        assert_eq!(row.value("small"), Some(&Value::Uint(u64::MAX)));
        assert_eq!(row.value("signed"), Some(&Value::Int(-1)));

        let misfit = "the record's value is not of the column's type, or does not fit it";
        for (case, unfit, column) in [
            (
                "an unsigned value past u64",
                record(U256::from(u64::MAX) + U256::ONE, I256::ZERO),
                "small",
            ),
            (
                "a signed value past i64",
                record(U256::ZERO, I256::MAX),
                "signed",
            ),
        ] {
            let error = schema
                .derived_row(&chain(), &unfit)
                .expect_err(case)
                .to_string();
            assert_eq!(error, format!("p_ints.{column}: {misfit}"), "{case}");
        }
    }

    /// A field out of order, of the wrong type, too wide for its column, missing, or
    /// surplus is refused rather than stored, naming the column it did not fit; so is a
    /// record for a table the schema does not have.
    #[test]
    fn a_record_that_does_not_fit_is_refused() {
        let schema = derived_schema();
        let chain = ChainId::new("base");
        let with = |change: fn(&mut Vec<DerivedField>)| {
            let mut fields = fields();
            change(&mut fields);
            derived(fields)
        };
        let misnamed = "the record names another column here";
        let misfit = "the record's value is not of the column's type, or does not fit it";
        let cases = [
            (
                "out of order",
                with(|fields| fields.swap(0, 1)),
                format!("p_rows.amount: {misnamed}"),
            ),
            (
                "the wrong type",
                with(|fields| {
                    fields[2].value = TypedValue::Address {
                        value: Address::ZERO,
                    };
                }),
                format!("p_rows.buy: {misfit}"),
            ),
            (
                "too wide, under a label that claims it fits",
                with(|fields| {
                    fields[1].value = TypedValue::Int {
                        value: I256::try_from(i128::from(i64::MIN) - 1).expect("fits"),
                        bits: 16,
                    };
                }),
                format!("p_rows.bin: {misfit}"),
            ),
            (
                "surplus",
                with(|fields| fields.push(field("extra", TypedValue::Bool { value: false }))),
                format!("p_rows.block_number: {misnamed}"),
            ),
            (
                "missing",
                with(|fields| {
                    fields.pop();
                }),
                "a p_rows row has 11 values for 12 columns".to_owned(),
            ),
            (
                "an unknown table",
                Derived {
                    table: "p_other".into(),
                    ..derived(fields())
                },
                "no derived table is named p_other".to_owned(),
            ),
        ];
        for (label, record, expected) in cases {
            let error = schema
                .derived_row(&chain, &record)
                .expect_err(label)
                .to_string();
            assert_eq!(error, expected, "{label}");
        }
    }
}
