//! What a run that stores adds: opening the stores, bringing them to one block, and
//! running ingest into them. A build without a store has none of it, so the whole module
//! is behind the `store` feature rather than each item in it.

use std::sync::Arc;

use futures_util::future::try_join_all;
use tracing::{Instrument as _, info, info_span};

use crate::decode::{Catalog, Decoder, DecodingSink};
use crate::ingest::pipeline::{Machine, PipelineError};
use crate::ingest::source::BlockSource;
use crate::sink::any_store::AnyStore;
use crate::sink::resume::{Opened, ReadBack, read_back};
use crate::sink::route::{Router, StoreBackend};
use crate::sink::stop::Stop;
use crate::sink::store_runtime::StoreRuntime;
use crate::sink::{self, SinkError, StoredContract};
use crate::window::Ledger;
use crate::wire::envelope::ChainId;

use super::{Pipeline, RuntimeError, StoreRoute};

/// How many batches of handed-over contracts wait for the decode stage, which takes them
/// at each block's marker. The watch sends a batch a read, and waits when this many are
/// queued.
#[cfg(feature = "delta")]
const HANDED_QUEUE: usize = 16;

impl<B: BlockSource + 'static> Pipeline<B> {
    /// Opens every store `routes` names, each with the tables routed to it and on a
    /// runtime of its own (see `crate::sink::store_runtime`), so what opening spawns — a
    /// connection's task, the lake's checkpoints and maintenance — runs there too, and
    /// reads each back as soon as it has opened. Opened before ingest starts, so a bad
    /// path or connection fails at startup rather than after the first block.
    ///
    /// # Errors
    ///
    /// A store that fails to open fails the call at once. One that fails to read back
    /// does so only once every store has opened, so an open's error, which may be a
    /// fault in the settings, is never hidden behind a read's that is not.
    pub(super) async fn open(
        &self,
        routes: Vec<StoreRoute>,
    ) -> Result<Vec<ReadBack<AnyStore>>, RuntimeError> {
        let chain = self.source.chain().as_str().to_owned();
        // Each store opens and reads back on its own runtime, so they do at once rather
        // than each waiting out the last: the database's read of its contracts, some
        // 20 s on Robinhood, overlaps the lake's open rather than following it.
        let opens = routes.into_iter().map(|StoreRoute { settings, tables }| {
            let backend = settings.backend();
            let batching = settings.batching();
            let schema = Arc::new(self.schema.select(&tables));
            let chain = chain.clone();
            async move {
                let runtime = StoreRuntime::dedicated(backend).map_err(|source| {
                    RuntimeError::StoreRuntime {
                        store: backend,
                        source,
                    }
                })?;
                let store = runtime
                    .run(async move { AnyStore::open(settings, schema, &chain).await })
                    .await
                    .map_err(opening(backend))?;
                let opened = Opened {
                    backend,
                    store,
                    batching,
                    tables,
                    runtime,
                };
                Ok::<_, RuntimeError>(read_back(opened).await)
            }
        });
        let read = try_join_all(opens).await?;
        Ok(read.into_iter().collect::<Result<_, _>>()?)
    }

    /// Runs against open `stores`, each with what it read back (see [`read_back`]): brings
    /// them to one block, then ingests into each the tables routed to it, every store
    /// committing as its batching says, until ingest or a store stops or `stop` is
    /// requested.
    ///
    /// # Errors
    ///
    /// As [`Pipeline::run`], less opening the stores.
    pub(crate) async fn run_with_stores<S: sink::Store>(
        self,
        stores: Vec<ReadBack<S>>,
        mut stop: Stop,
    ) -> Result<(), RuntimeError> {
        let Self {
            source,
            start_block,
            stop_block,
            mut catalog,
            undo_window,
            schema,
            #[cfg(feature = "delta")]
            watch,
        } = self;
        let chain = source.chain().clone();
        // A stop while resuming drops it part-way; see "Shutdown" in the module docs.
        let (stores, resumed) = tokio::select! {
            biased;
            () = stop.wait() => return Ok(()),
            resumed = sink::resume::resume(stores, undo_window) => resumed?,
        };
        let subscribed: std::collections::HashSet<_> = stores
            .iter()
            .flat_map(|store| store.tables.iter().copied())
            .collect();
        catalog.retain_subscribed(&subscribed);
        let decoder = restore(catalog, &chain, resumed.contracts);
        let ledger = ledger(&chain, resumed.ledger);

        let mut sinks = Vec::with_capacity(stores.len());
        let mut drains = Vec::with_capacity(stores.len());
        for Opened {
            backend,
            mut store,
            batching,
            tables,
            runtime,
        } in stores
        {
            let (sender, receiver) = sink::channel::ChannelSink::new(backend);
            // On the store's own runtime, so its commits never wait behind ingest's work
            // or another store's, nor theirs behind its own.
            let stopping = stop.clone();
            let drain = async move { receiver.drain(&mut store, batching, stopping).await }
                .instrument(info_span!("storage", store = %backend));
            let drain = runtime.spawn(drain);
            // The runtime is held until its drain is joined, and let go after.
            drains.push((backend, drain, runtime));
            sinks.push((sender, tables));
        }

        let decoding = DecodingSink::new(decoder, Router::new(Arc::clone(&schema), sinks))
            .holding(resumed.held);
        // The watch on the lake's backfills, on a task of its own so ingest never waits
        // on it, and ended with ingest.
        #[cfg(feature = "delta")]
        let (decoding, watching) = match watch {
            Some(watch) => {
                let (handed, handing) = tokio::sync::mpsc::channel(HANDED_QUEUE);
                let watching = tokio::spawn(watch.run(schema, chain.clone(), handed));
                (
                    decoding.with_handoffs(resumed.handoffs, handing),
                    Some(watching),
                )
            }
            None => (decoding, None),
        };
        #[cfg(not(feature = "delta"))]
        let _ = (schema, resumed.handoffs);
        let ingest = Machine::new(source, decoding, ledger).run(start_block, stop_block);
        // A stop drops ingest, a crash to it; the stores hear the stop in their drains.
        let ingest = tokio::select! {
            biased;
            () = stop.wait() => Ok(()),
            ended = ingest => ended,
        };
        #[cfg(feature = "delta")]
        if let Some(watching) = watching {
            watching.abort();
        }

        // Ingest's halves of the channels are gone by now, so each store drains what is
        // queued, or on a stop finishes its commit under way, and ends. The join order is
        // [`finish`].
        let mut stopped = Vec::with_capacity(drains.len());
        for (backend, drain, _runtime) in drains {
            stopped.push((backend, drain.await));
        }
        finish(stopped, ingest)
    }
}

/// The decoder over `catalog` with the contracts a previous run discovered, as the
/// stores read them back.
fn restore(catalog: Catalog, chain: &ChainId, stored: Vec<StoredContract>) -> Decoder {
    let decoder = Decoder::new(catalog, stored);
    info!(%chain, restored = decoder.discovered(), contracts = decoder.contracts(),
        "discovered contracts restored");
    decoder
}

/// The accepted blocks a previous run committed, as ingest takes them.
pub(super) fn ledger(chain: &ChainId, stored: Ledger) -> Ledger {
    if let (Some(oldest), Some(tip)) = (stored.blocks().first(), stored.blocks().last()) {
        info!(%chain, from = oldest.height, tip = tip.height, hash = %tip.hash,
            "accepted blocks restored");
    } else {
        info!(%chain, "no accepted blocks stored; starting fresh");
    }
    stored
}

/// The error for `store` failing to open.
fn opening(store: StoreBackend) -> impl FnOnce(sink::StoreError) -> RuntimeError {
    move |source| RuntimeError::OpenStore { store, source }
}

/// How each store's drain ended, as its task returned it.
pub(super) type Stopped = (
    StoreBackend,
    Result<Result<u64, SinkError>, tokio::task::JoinError>,
);

/// Reports how the tasks stopped.
///
/// The stores come first, in the order they were opened. A store's error is a rejected
/// write, and its panic is a `JoinError`: the writer died outside the store's own error
/// path (an unwrap on a row width, say), which is neither a store failure nor an ingest
/// failure. Ingest's error on this path is the failed send that followed —
/// [`crate::sink::SinkError::StorageClosed`] — so it is returned only when every store
/// itself finished.
pub(super) fn finish(
    stopped: Vec<Stopped>,
    ingest: Result<(), PipelineError>,
) -> Result<(), RuntimeError> {
    for (store, drained) in stopped {
        match drained {
            Ok(Ok(stored)) => info!(%store, stored, "storage stopped"),
            Ok(Err(source)) => return Err(RuntimeError::Storage { store, source }),
            Err(source) => return Err(RuntimeError::StorageTaskPanicked { store, source }),
        }
    }
    ingest?;
    Ok(())
}
