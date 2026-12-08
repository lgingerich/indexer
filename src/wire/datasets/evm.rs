//! EVM dataset records.
//!
//! Each struct is one normalized dataset table with a natural key, so a row maps
//! to a persistence row without further flattening. Either source fills them: an RPC
//! node, or `HyperSync`'s blocks, transactions, and logs tables for a backfill, which
//! carry the same fields (see `ingest::source`). The RPC source reads:
//!
//! | Dataset | RPC source | Natural key |
//! | --- | --- | --- |
//! | [`Block`] | `eth_getBlockByNumber` | `hash` |
//! | [`Transaction`] | the block's `transactions` array, joined to its receipt | `(block_hash, hash)` |
//! | [`Log`] | a receipt's `logs` array | `(block_hash, transaction_hash, log_index)` |
//!
//! The decode stage produces three more from a log, after it:
//!
//! | Dataset | Produced from | Natural key |
//! | --- | --- | --- |
//! | [`Decoded`] | a log decoded against its contract's ABI | `(block_hash, transaction_hash, log_index, selector, event_id)` |
//! | [`Contract`] | a factory's creation log | `(block_hash, transaction_hash, log_index, address)` |
//! | [`Derived`] | one decoded log, by a derivation | `(block_hash, transaction_hash, log_index, table, row)` |
//!
//! Every key is the natural key's fields joined by `:`. A block's and a transaction's
//! end in a dataset tag (`:block`, `:tx`). A log's has none, deliberately: the records
//! produced from a log extend its key as a prefix — a decoded record with
//! `:selector:event_id:decoded`, a discovered contract with `:address:contract`, and a
//! derived row with `:table:row`, which has no tag either — so a child's key starts with
//! its log's. That prefix is not a join on its own, because log 3's key is also a prefix
//! of log 30's; join on the columns, or on the log's key followed by `:`. The keys are
//! persisted primary keys, so their shapes do not change.
//!
//! Every key carries the block's
//! **hash**, not its number: a height says where a block sat, the hash says *which*
//! block sat there, and only the second tells two rows apart. A reorg replaces the block
//! at a height with a different one. A transaction re-included there keeps its signed
//! hash, and its logs sit at the same height, in the same transaction, at
//! the same index — so a key built without the block hash would name two physically
//! distinct rows identically. Inclusion fields on the transaction itself
//! (`transaction_index`, `block_timestamp`, the effective `gas_price`) differ the same way.
//!
//! `block_number` is deliberately *not* in the key. It is recoverable from the row, and
//! the block hash identifies the block on its own, so a key carrying both states the
//! same fact twice. Ordering and partitioning use the `number` column, which is a
//! number for exactly that purpose; a key is an identity, not a sort prefix.
//!
//! Every dataset that outlives its block carries `block_timestamp`, denormalized
//! from the block header. A store partitions and clusters on time rather than
//! height, and the alternative is a join back to the [`Block`] row, which may not be
//! in the same batch.
//!
//! Datasets reference each other by scalar key, never by embedding: a block holds
//! its transactions' hashes, not the transactions. That keeps a row a fixed shape
//! and lets a store load children by key.
//!
//! Every field is present and typed; nothing is kept as opaque JSON, so a consumer
//! can persist a row without decoding. Field types come from `alloy-primitives`
//! ([`Address`], [`B256`], [`U256`], `Bytes`) and `alloy-rpc-types-eth`
//! ([`AccessList`], `SignedAuthorization`, [`Withdrawal`]). Integer fields carry `#[serde(with =
//! "alloy_serde::quantity")]` so they render as the Ethereum JSON-RPC "quantity"
//! form (`0x` hex) the node itself uses, not as bare JSON numbers; `U256` and the
//! byte/address types already serialize to their canonical `0x` forms.
//!
//! An absent value is `null`, never an omitted key, so every line of a dataset carries
//! the same keys and a consumer handles one kind of absence rather than two. A missing
//! key still reads as `None`, so a line written before a field existed parses. The whole
//! envelope is pinned by `every_variant_round_trips_through_json_with_unique_keys` in
//! [`crate::wire::envelope`].

use std::borrow::Cow;
use std::sync::Arc;

use alloy_primitives::{Address, B64, B256, BlockHash, Bloom, Bytes, TxHash, U256};
use alloy_rpc_types_eth::{AccessList, SignedAuthorization, Withdrawal};
use serde::{Deserialize, Serialize};

use crate::wire::typed::{AbiType, TypedValue};

/// Block header and metadata, from `eth_getBlockByNumber` or `HyperSync`'s blocks table.
///
/// Natural key is `hash`: the hash pins which block held a number, so a reorg yields a
/// new row at the same number. `transaction_hashes` is the block's transactions in
/// order, referenced by key rather than embedded.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Block {
    /// Height of the chain, in blocks.
    #[serde(with = "alloy_serde::quantity")]
    pub number: u64,
    /// Unique identifier of this block.
    pub hash: BlockHash,
    /// Identifier of the parent block.
    pub parent_hash: BlockHash,
    /// Timestamp for when the block was collated.
    #[serde(with = "alloy_serde::quantity")]
    pub timestamp: u64,
    /// Hash of the generated proof-of-work; `B64::ZERO` post-merge.
    pub nonce: B64,
    /// Keccak hash of the ommers (uncle) list.
    pub ommers_hash: B256,
    /// Root of the transaction trie.
    pub transactions_root: B256,
    /// Root of the final state trie.
    pub state_root: B256,
    /// Root of the receipts trie.
    pub receipts_root: B256,
    /// Root of the withdrawals list; `None` before EIP-4895.
    pub withdrawals_root: Option<B256>,
    /// Bloom filter for the block's logs.
    pub logs_bloom: Bloom,
    /// Address of the block's beneficiary.
    pub miner: Address,
    /// Difficulty of this block.
    pub difficulty: U256,
    /// Total difficulty of the chain up to this block; deprecated.
    pub total_difficulty: Option<U256>,
    /// Size of this block in bytes.
    pub size: Option<U256>,
    /// Arbitrary data relevant to this block.
    pub extra_data: Bytes,
    /// Gas limit of this block.
    #[serde(with = "alloy_serde::quantity")]
    pub gas_limit: u64,
    /// Total gas used by this block's transactions.
    #[serde(with = "alloy_serde::quantity")]
    pub gas_used: u64,
    /// Number of transactions in this block.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_count: u64,
    /// Minimum gas price required for inclusion, in wei; `None` before EIP-1559.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub base_fee_per_gas: Option<u64>,
    /// Total blob gas used by this block's blob transactions; EIP-4844.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub blob_gas_used: Option<u64>,
    /// Excess blob gas carried from the parent; EIP-4844.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub excess_blob_gas: Option<u64>,
    /// Root of the parent beacon block; EIP-4788.
    pub parent_beacon_block_root: Option<B256>,
    /// The header's `mixHash`: proof-of-work's mix digest, post-merge the beacon
    /// chain's `prevRandao`, and on an Arbitrum chain the packed send count and L1
    /// block number. `None` when the node omits it.
    pub mix_hash: Option<B256>,
    /// Validator withdrawals this block processes, in order; EIP-4895. `None` before
    /// the merge and on a chain without them, empty on a block with none.
    pub withdrawals: Option<Vec<Withdrawal>>,
    /// Hash of the execution-layer requests; EIP-7685.
    pub requests_hash: Option<B256>,
    /// The L1 block an Arbitrum chain's block is anchored to.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub l1_block_number: Option<u64>,
    /// How many L2-to-L1 messages an Arbitrum chain has sent, through this block.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub send_count: Option<u64>,
    /// Root of an Arbitrum chain's outbox Merkle tree of L2-to-L1 messages.
    pub send_root: Option<B256>,
    /// Hashes of the ommers (uncles) this block includes.
    pub ommers: Vec<BlockHash>,
    /// Hashes of this block's transactions, in index order.
    pub transaction_hashes: Vec<TxHash>,
}

impl Block {
    /// A key that is stable across redelivery and unique per canonical block.
    #[must_use]
    pub fn dedupe_key(&self) -> String {
        format!("{}:block", self.hash)
    }
}

/// One transaction, from its block's `transactions` array or `HyperSync`'s transactions
/// table, joined to its receipt.
///
/// A receipt is the transaction's execution result, exactly one per inclusion and keyed
/// the same way, so it is not a table of its own: its fields are carried here with
/// Allium's `receipt_` prefix, as in `ethereum.raw.transactions`. The receipt's copies
/// of the transaction's own fields (hash, index, sender, recipient, type) are not
/// repeated, and its `logs` are published as their own [`Log`] dataset.
///
/// Natural key is `(block_hash, hash)`. The transaction hash identifies the signed
/// transaction. The block hash keeps a re-included copy in a replacement block as its
/// own row: `block_number`, `transaction_index`, `block_timestamp`, and the effective
/// `gas_price` can differ between the two.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Transaction {
    /// Unique identifier of this transaction.
    pub hash: TxHash,
    /// Nonce of the sending account.
    #[serde(with = "alloy_serde::quantity")]
    pub nonce: u64,
    /// Position of this transaction within its block.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_index: u64,
    /// Address of the sending party.
    pub from: Address,
    /// Address of the receiving party; `None` when this transaction deploys a contract.
    pub to: Option<Address>,
    /// Value transferred, in wei.
    pub value: U256,
    /// Gas allocated to this transaction.
    #[serde(with = "alloy_serde::quantity")]
    pub gas: u64,
    /// The gas price the node reported, in wei.
    ///
    /// Whatever the source returned in `gasPrice`, which is `Some` for every
    /// transaction type — for an EIP-1559 transaction a node reports the price actually
    /// paid, so this is that transaction's `effective_gas_price` and not the ceiling it
    /// was signed with. Deliberately the node's own field rather than the consensus
    /// accessor, which would be `None` for a dynamic-fee type.
    ///
    /// `max_fee_per_gas` is the ceiling; this is what was paid. They differ on every
    /// EIP-1559 transaction.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub gas_price: Option<u128>,
    /// Maximum fee per gas, in wei; EIP-1559.
    ///
    /// `None` when the transaction carries no such cap — a legacy or EIP-2930
    /// transaction, or a chain-specific type the node does not give one. The field is
    /// `null` rather than defaulted, so a consumer can tell "no cap" from a real cap of
    /// zero; [`Transaction::gas_price`] is the price actually paid either way.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub max_fee_per_gas: Option<u128>,
    /// Maximum priority fee per gas, in wei; EIP-1559.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub max_priority_fee_per_gas: Option<u128>,
    /// Maximum fee per blob gas, in wei; EIP-4844.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub max_fee_per_blob_gas: Option<u128>,
    /// Calldata sent with this transaction.
    pub input: Bytes,
    /// Transaction type: 0 legacy, 1 access list, 2 dynamic fee, 3 blob, 4 set-code.
    ///
    /// Kept as the raw `u8` rather than a fixed enum, because non-Ethereum EVM
    /// chains use types outside 0-4 — an OP-stack deposit is `0x7e`, an Arbitrum
    /// retry `0x6a` — and they must round-trip unmodified.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_type: u8,
    /// Chain this transaction is valid on, from EIP-155.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub chain_id: Option<u64>,
    /// Access list; EIP-2930.
    pub access_list: Option<AccessList>,
    /// Versioned blob hashes carried by this transaction; EIP-4844.
    pub blob_versioned_hashes: Option<Vec<B256>>,
    /// Authorization list; EIP-7702.
    pub authorization_list: Option<Vec<SignedAuthorization>>,
    /// The signature's `r`. `None` for a type the node gives no signature, such as an
    /// OP-stack deposit.
    pub r: Option<U256>,
    /// The signature's `s`.
    pub s: Option<U256>,
    /// The signature's `v` as the node reports it: for a legacy transaction the
    /// EIP-155 value carrying the chain id (or 27/28 before it), for a typed one the
    /// parity.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub v: Option<u128>,
    /// The signature's parity, 0 or 1, for a typed transaction; a legacy one carries
    /// it in `v` alone.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub y_parity: Option<u8>,
    /// Success status of the transaction, from its receipt.
    pub receipt_status: bool,
    /// Gas used by this transaction alone.
    #[serde(with = "alloy_serde::quantity")]
    pub receipt_gas_used: u64,
    /// Total gas used in the block when this transaction was executed.
    #[serde(with = "alloy_serde::quantity")]
    pub receipt_cumulative_gas_used: u64,
    /// Effective gas price paid, in wei.
    #[serde(with = "alloy_serde::quantity")]
    pub receipt_effective_gas_price: u128,
    /// Address of the created contract, if this was a deployment.
    pub receipt_contract_address: Option<Address>,
    /// Bloom filter for this transaction's logs.
    pub receipt_logs_bloom: Bloom,
    /// Blob gas used; EIP-4844.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub receipt_blob_gas_used: Option<u64>,
    /// Blob gas price paid, in wei; EIP-4844.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub receipt_blob_gas_price: Option<u128>,
    /// Gas an Arbitrum chain charged this transaction for posting it to L1, included in
    /// `receipt_gas_used`.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub receipt_gas_used_for_l1: Option<u64>,
    /// The L1 block an Arbitrum chain saw when it executed this transaction.
    #[serde(default, with = "alloy_serde::quantity::opt")]
    pub receipt_l1_block_number: Option<u64>,
    /// Number of logs emitted by this transaction.
    #[serde(with = "alloy_serde::quantity")]
    pub log_count: u64,
    /// Block timestamp, denormalized for time-based partitioning.
    #[serde(with = "alloy_serde::quantity")]
    pub block_timestamp: u64,
    /// Height of the block containing this transaction.
    #[serde(with = "alloy_serde::quantity")]
    pub block_number: u64,
    /// Hash of the block containing this transaction.
    pub block_hash: BlockHash,
}

impl Transaction {
    /// A key that is stable across redelivery and unique per inclusion.
    ///
    /// Carries the block hash: a re-included transaction lands in a replacement block,
    /// and the two inclusions are different rows.
    #[must_use]
    pub fn dedupe_key(&self) -> String {
        format!("{}:{}:tx", self.block_hash, self.hash)
    }
}

/// One log, from a receipt's `logs` array or `HyperSync`'s logs table.
///
/// Natural key is `(block_hash, transaction_hash, log_index)`. Topics are flattened into
/// `topic0`..`topic3` so a row is fixed-shape; `topic0` is the event signature.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Log {
    /// Position of this log within its block.
    #[serde(with = "alloy_serde::quantity")]
    pub log_index: u64,
    /// Hash of the transaction that emitted this log.
    pub transaction_hash: TxHash,
    /// Position of the emitting transaction within its block.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_index: u64,
    /// Address of the contract that emitted this log.
    pub address: Address,
    /// The event signature hash, `topics[0]`.
    pub topic0: Option<B256>,
    /// First indexed topic.
    pub topic1: Option<B256>,
    /// Second indexed topic.
    pub topic2: Option<B256>,
    /// Third indexed topic.
    pub topic3: Option<B256>,
    /// Unindexed data, encoded per the event ABI.
    pub data: Bytes,
    /// Whether this log was removed by a reorg; the indexer reports reorgs
    /// separately, so this is carried as the source returned it.
    pub removed: bool,
    /// Height of the block containing this log.
    #[serde(with = "alloy_serde::quantity")]
    pub block_number: u64,
    /// Hash of the block containing this log.
    pub block_hash: BlockHash,
    /// Timestamp of the block containing this log, denormalized from its header.
    ///
    /// Carried on every dataset that outlives its block, because a store partitions
    /// and clusters on time rather than height, and reaching it otherwise means
    /// joining back to a [`Block`] that may not be in the same batch.
    #[serde(with = "alloy_serde::quantity")]
    pub block_timestamp: u64,
}

impl Log {
    /// A key that is stable across redelivery and unique per log.
    ///
    /// Carries the block hash, so a log in an orphaned block and the same transaction's
    /// log in the block that replaced it do not share a key.
    #[must_use]
    pub fn dedupe_key(&self) -> String {
        log_key(self.block_hash, self.transaction_hash, self.log_index)
    }
}

/// Display wrapper for a log's natural key prefix (`block_hash:transaction_hash:log_index`),
/// avoiding an intermediate `String` allocation when embedded in a larger `dedupe_key`.
struct LogKey(B256, TxHash, u64);

impl std::fmt::Display for LogKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}:{}", self.0, self.1, self.2)
    }
}

/// The natural key of a log: `block_hash:transaction_hash:log_index`.
///
/// One function rather than a `format!` on [`Log`] and another on each record produced
/// from a log ([`Decoded`], [`Contract`], [`Derived`]): their keys extend the log's as a
/// prefix, so the two must be byte-identical, and separate literals drift.
#[must_use]
pub fn log_key(block_hash: B256, transaction_hash: TxHash, log_index: u64) -> String {
    LogKey(block_hash, transaction_hash, log_index).to_string()
}

/// One decoded event argument: its ABI position, name, declared type, and value.
///
/// Names may be empty or repeated, so `position` is the unambiguous identity within
/// the complete event input list, before splitting indexed and body arguments.
/// The declared type preserves array element types even for empty arrays, and tuple
/// component names and types independently of whether the value is an indexed hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecodedArg {
    /// Zero-based position in the complete event input list.
    pub position: usize,
    /// The parameter name from the ABI, for example `amount0`; may be empty.
    pub name: Arc<str>,
    /// The declared ABI type, including recursive tuple component metadata.
    pub abi_type: Arc<AbiType>,
    /// The decoded value, or an opaque hash when an indexed value is not recoverable.
    pub value: TypedValue,
}

/// One log decoded against a contract ABI, as typed arguments.
///
/// Produced by the decode layer, not ingest: nothing in the ingest path knows an ABI,
/// so this record is only ever added after the raw log it came from. It is a *dataset*
/// rather than a control signal — a durable on-chain record a consumer can store —
/// and it carries everything needed to identify the row it becomes without a second
/// lookup.
///
/// The raw log it came from is referenced by [`Log::dedupe_key`], not embedded:
/// the stored raw log is the archive, so re-decoding with a later ABI is a replay of
/// that record rather than a re-fetch from a node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decoded {
    /// The identity of the event definition this log was decoded with: a hash of the
    /// event's name, parameter names, types, and indexed flags.
    ///
    /// Scoped to the one event, not the ABI file it came from, so editing an unrelated
    /// event in the same file leaves every existing row's key alone. A changed definition
    /// of *this* event produces a separate append-only decoded row even when the raw log
    /// and event selector are unchanged.
    pub event_id: B256,
    /// The event name from the ABI, for example `Transfer`.
    pub name: Arc<str>,
    /// The contract that emitted the log.
    pub address: Address,
    /// What the contract is, from its protocol manifest, for example `uniswap_v3`.
    ///
    /// Not derivable from the ABI: an ABI is a list of signatures and says nothing
    /// about which protocol an address implements. It comes from the manifest that
    /// listed or discovered the address, so a consumer can group a record by protocol
    /// without knowing any address.
    ///
    /// Deliberately *not* accompanied by a dataset name. Which table an event's rows
    /// belong to depends on context this stage does not have — which token a pool
    /// trades, how many decimals it has — and on modeling choices that change for
    /// reasons the decoder should not care about. The decoder supplies the protocol as
    /// a fact; the projection supplies the dataset.
    pub protocol: Arc<str>,
    /// Which of the protocol's contracts emitted it, from its manifest, for example
    /// `UniswapV3Pool`.
    ///
    /// With the protocol and the event, this names the one typed table the record is
    /// also stored in: two contracts of a protocol may emit the same event, and each
    /// gets its own table.
    pub contract: Arc<str>,
    /// The event selector, `keccak256` of its signature.
    ///
    /// [`B256::ZERO`] for an anonymous event, which has no selector in `topic0`. A
    /// zero selector is not a valid `keccak256` of a signature, so it cannot collide
    /// with a real one.
    pub selector: B256,
    /// The event's human-readable signature, for example
    /// `Transfer(address,address,uint256)`.
    ///
    /// Carried because a selector alone is not a readable name, and a consumer
    /// debugging a decode should not have to compute one back from the selector.
    pub signature: Arc<str>,
    /// Whether the ABI declares this event anonymous.
    ///
    /// An anonymous event's `topic0` is its first indexed argument rather than a
    /// selector, so a consumer that wants to reconstruct the log's topics needs to
    /// know not to prefix them with [`selector`](Self::selector).
    pub anonymous: bool,
    /// The transaction that emitted the log.
    pub transaction_hash: TxHash,
    /// The emitting transaction's position in its block.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_index: u64,
    /// The log's position in its block.
    #[serde(with = "alloy_serde::quantity")]
    pub log_index: u64,
    /// The indexed arguments, in ABI order, with original positions and declared types.
    pub indexed: Vec<DecodedArg>,
    /// The non-indexed arguments, in ABI order, with original positions and declared types.
    pub body: Vec<DecodedArg>,
    /// Height of the block containing this log.
    #[serde(with = "alloy_serde::quantity")]
    pub block_number: u64,
    /// Hash of the block containing this log.
    pub block_hash: B256,
    /// Timestamp of the block containing this log, denormalized from its header.
    #[serde(with = "alloy_serde::quantity")]
    pub block_timestamp: u64,
}

impl Decoded {
    /// Argument `position` among all the event's inputs, whether indexed or in the body.
    #[must_use]
    pub fn argument(&self, position: usize) -> Option<&DecodedArg> {
        self.indexed
            .iter()
            .chain(&self.body)
            .find(|argument| argument.position == position)
    }

    /// A key that is stable across redelivery and unique per decoded record.
    ///
    /// Built from the raw log's natural key, event selector, and event identity:
    /// `block_hash:transaction_hash:log_index:selector:event_id:decoded`.
    /// Redelivery of the same interpretation deduplicates, while a changed event
    /// definition yields a separate append-only interpretation. The block hash also keeps an orphaned
    /// log's interpretation separate from its replacement's.
    #[must_use]
    pub fn dedupe_key(&self) -> String {
        format!(
            "{}:{}:{}:decoded",
            LogKey(self.block_hash, self.transaction_hash, self.log_index),
            self.selector,
            self.event_id
        )
    }
}

/// A contract the decode stage discovered from its creation event.
///
/// Modeled on the provenance columns of Allium's `dex.pools`: the contract, the
/// factory that created it, and the creation log's position. A factory names each child
/// in an event — Uniswap V3's `PoolCreated.pool` — and a protocol manifest says which
/// argument; see [`crate::decode`]. Contracts listed by address in a manifest are seeds
/// and are not published here.
///
/// Natural key is `(block_hash, transaction_hash, log_index, address)`: the creation log
/// plus the child, so a creation in an orphaned block and its replay in the replacement
/// are different rows, and a `reorg` deletes the orphaned one like any other row.
/// The store holding these rows is how discovered contracts survive a restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contract {
    /// The protocol the contract belongs to, from its manifest, for example `uniswap_v3`.
    pub protocol: String,
    /// The contract's name within its protocol, from its ABI file, for example
    /// `UniswapV3Pool`.
    pub name: String,
    /// The discovered contract.
    pub address: Address,
    /// The contract that emitted the creation event.
    pub factory_address: Address,
    /// The transaction that emitted the creation event.
    pub transaction_hash: TxHash,
    /// The creating transaction's position in its block.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_index: u64,
    /// The creation log's position in its block.
    #[serde(with = "alloy_serde::quantity")]
    pub log_index: u64,
    /// Height of the block containing the creation log.
    #[serde(with = "alloy_serde::quantity")]
    pub block_number: u64,
    /// Hash of the block containing the creation log.
    pub block_hash: B256,
    /// Timestamp of the block containing the creation log, denormalized from its header.
    #[serde(with = "alloy_serde::quantity")]
    pub block_timestamp: u64,
}

impl Contract {
    /// A key that is stable across redelivery and unique per discovery:
    /// `block_hash:transaction_hash:log_index:address:contract`.
    #[must_use]
    pub fn dedupe_key(&self) -> String {
        // `{:#x}`, not `Display`: an address displays checksummed, and every key is
        // lowercase hex like the node's own encoding.
        format!(
            "{}:{:#x}:contract",
            LogKey(self.block_hash, self.transaction_hash, self.log_index),
            self.address
        )
    }
}

/// One row a derivation computed from a single decoded log.
///
/// Produced by the decode stage's derivations, after the decoded record it came from. A derivation
/// names its table, and the record carries that table's values beside the log's own
/// identity, so a store renders it like an event table's row and a `reorg` deletes it by
/// its block like any other.
///
/// Natural key is `(block_hash, transaction_hash, log_index, table, row)`: a derivation may
/// compute several rows from one log, numbered in the order it computes them, and the
/// block hash keeps an orphaned log's rows apart from its replacement's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Derived {
    /// The derived table, for example `metric_v1_swaps`.
    pub table: Cow<'static, str>,
    /// The contract that emitted the log.
    pub address: Address,
    /// The transaction that emitted the log.
    pub transaction_hash: TxHash,
    /// The emitting transaction's position in its block.
    #[serde(with = "alloy_serde::quantity")]
    pub transaction_index: u64,
    /// The log's position in its block.
    #[serde(with = "alloy_serde::quantity")]
    pub log_index: u64,
    /// This row's position among the rows its derivation computed from the log, from 0.
    #[serde(with = "alloy_serde::quantity")]
    pub row: u64,
    /// The account that sent the transaction, denormalized from it as Allium's
    /// `dex.trades` carries it. `None` only when the transaction was not fetched.
    pub transaction_from_address: Option<Address>,
    /// The transaction's recipient. `None` when it deployed a contract, or was not
    /// fetched.
    pub transaction_to_address: Option<Address>,
    /// The table's own values, in its column order.
    pub fields: Vec<DerivedField>,
    /// Height of the block containing the log.
    #[serde(with = "alloy_serde::quantity")]
    pub block_number: u64,
    /// Hash of the block containing the log.
    pub block_hash: B256,
    /// Timestamp of the block containing the log, denormalized from its header.
    #[serde(with = "alloy_serde::quantity")]
    pub block_timestamp: u64,
}

impl Derived {
    /// A key that is stable across redelivery and unique per derived row:
    /// `block_hash:transaction_hash:log_index:table:row`.
    #[must_use]
    pub fn dedupe_key(&self) -> String {
        format!(
            "{}:{}:{}",
            LogKey(self.block_hash, self.transaction_hash, self.log_index),
            self.table,
            self.row
        )
    }
}

/// One value of a [`Derived`] row, under its column's name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedField {
    /// The column, for example `amount0_raw`.
    pub name: Cow<'static, str>,
    /// The value, typed as the decoded arguments are.
    pub value: TypedValue,
}
