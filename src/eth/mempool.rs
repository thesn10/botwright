//! Mempool collector: pending transactions from a node subscription, delivered to the engine.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{StreamExt, TryStream, stream};
use lru::LruCache;
use tokio::sync::watch;

use super::ProviderSource;
use super::alloy::network::{Ethereum, Network};
use super::alloy::primitives::{Address, TxHash};
use super::alloy::providers::Provider;
use crate::{Collector, CollectorError, Item};

mod session;

use session::{Seen, Session};

/// A transaction seen in the mempool.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingTransaction<T> {
    /// Transaction hash.
    pub hash: TxHash,
    /// The transaction as returned by `eth_getTransactionByHash` or the filtered subscription.
    pub transaction: T,
}

/// Subscribes to `newPendingTransactions` and loads every transaction with
/// `eth_getTransactionByHash`, up to `max_in_flight` at a time. Transactions that are already gone
/// (`null`) are skipped; an LRU cache drops hashes seen before. On Alchemy,
/// [`alchemy_to_addresses`](Self::alchemy_to_addresses) filters at the provider instead.
///
/// Implements `Collector<E>` for every `E: From<PendingTransaction<N::TransactionResponse>>`.
/// Worth it on chains with a public mempool, not on sequencer chains.
pub struct MempoolCollector<N: Network = Ethereum> {
    name: String,
    source: ProviderSource<N>,
    max_in_flight: usize,
    seen: Arc<Mutex<Seen>>,
    alchemy_to: Option<watch::Receiver<Vec<Address>>>,
    silence_timeout: Option<Duration>,
}

impl<N: Network> fmt::Debug for MempoolCollector<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MempoolCollector")
            .field("name", &self.name)
            .field("source", &self.source)
            .field("max_in_flight", &self.max_in_flight)
            .field("silence_timeout", &self.silence_timeout)
            .finish_non_exhaustive()
    }
}

const DEFAULT_SEEN: NonZeroUsize = NonZeroUsize::new(65_536).expect("non-zero");

const DEFAULT_FILTERED_SILENCE: Duration = Duration::from_secs(300);

impl MempoolCollector<Ethereum> {
    /// Opens a fresh WebSocket connection on every connect; for other networks use
    /// [`from_source`](Self::from_source) with [`ProviderSource::ws`].
    pub fn ws(name: impl Into<String>, url: impl Into<String>) -> Self {
        Self::from_source(name, ProviderSource::ws(url))
    }
}

impl<N: Network> MempoolCollector<N> {
    /// Uses `provider` for every connection; it must support subscriptions.
    pub fn new(name: impl Into<String>, provider: impl Provider<N> + 'static) -> Self {
        Self::from_source(name, ProviderSource::shared(provider))
    }

    /// Uses the given provider source.
    pub fn from_source(name: impl Into<String>, source: ProviderSource<N>) -> Self {
        Self {
            name: name.into(),
            source,
            max_in_flight: 256,
            seen: Arc::new(Mutex::new(LruCache::new(DEFAULT_SEEN))),
            alchemy_to: None,
            silence_timeout: None,
        }
    }

    /// Concurrent `eth_getTransactionByHash` requests, default 256.
    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.max_in_flight = n.max(1);
        self
    }

    /// Number of hashes remembered for deduplication, default 65536.
    pub fn dedupe_capacity(self, n: NonZeroUsize) -> Self {
        Self {
            seen: Arc::new(Mutex::new(LruCache::new(n))),
            ..self
        }
    }

    /// Alchemy only: receive just the transactions sent to these addresses, through
    /// `alchemy_pendingTransactions` with `toAddress` and full transaction bodies.
    ///
    /// - While the list is empty, the plain `newPendingTransactions` subscription is used.
    /// - More than 1000 addresses are split over several subscriptions.
    /// - On a change the new subscriptions are opened before the old ones are closed.
    /// - If the node rejects the subscription, a warning is logged and the plain subscription is
    ///   used until the next change of the list or the next reconnect.
    /// - [`silence_timeout`](Self::silence_timeout) defaults to 5 minutes.
    ///
    /// Use it with [`ws`](Self::ws): alloy shares equal subscriptions within one provider, so
    /// closing one here would also close it for other users of a shared provider.
    pub fn alchemy_to_addresses(mut self, addresses: watch::Receiver<Vec<Address>>) -> Self {
        self.alchemy_to = Some(addresses);
        self
    }

    /// Ends the stream with an error, so that the engine reconnects, when no subscription sends
    /// anything for `limit`. Off by default, 5 minutes with
    /// [`alchemy_to_addresses`](Self::alchemy_to_addresses).
    pub fn silence_timeout(mut self, limit: Duration) -> Self {
        self.silence_timeout = Some(limit);
        self
    }
}

impl<N, E> Collector<E> for MempoolCollector<N>
where
    N: Network,
    E: From<PendingTransaction<N::TransactionResponse>> + Send + Sync + 'static,
{
    type Cursor = ();

    fn name(&self) -> &str {
        &self.name
    }

    async fn connect(
        &self,
        _resume: Option<()>,
    ) -> Result<
        impl TryStream<Ok = Item<E, ()>, Error = CollectorError> + Send + 'static,
        CollectorError,
    > {
        let default_silence = self.alchemy_to.as_ref().map(|_| DEFAULT_FILTERED_SILENCE);
        let session = Session::open(
            self.source.connect().await?,
            Arc::clone(&self.seen),
            self.max_in_flight,
            self.alchemy_to.clone(),
            self.silence_timeout.or(default_silence),
        )
        .await?;

        Ok(stream::unfold(Some(session), Session::step)
            .filter_map(|step| async move { step.transpose() })
            .map(|step| step.map(|transaction| Item::event(E::from(transaction)))))
    }
}
