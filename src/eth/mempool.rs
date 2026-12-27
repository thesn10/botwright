//! Mempool collector: pending transactions from a node subscription, delivered to the engine.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::ProviderSource;
use super::alloy::network::{Ethereum, Network};
use super::alloy::primitives::TxHash;
use super::alloy::providers::Provider;
use crate::{Collector, CollectorError, Item};
use futures::{StreamExt, TryStream, stream};
use lru::LruCache;

mod session;
mod subscription;

use session::{Seen, Session};
pub use subscription::{AddressList, AlchemyPending, MempoolSubscription};

/// A transaction seen in the mempool.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingTransaction<T> {
    /// Transaction hash.
    pub hash: TxHash,
    /// The transaction as returned by `eth_getTransactionByHash` or Alchemy's subscription.
    pub transaction: T,
}

/// Subscribes to `newPendingTransactions` and loads every transaction with
/// `eth_getTransactionByHash`, up to `max_in_flight` at a time. Transactions that are already gone
/// (`null`) are skipped; an LRU cache drops hashes seen before. This is the default of
/// [`subscription`](Self::subscription), which can select a provider-side filter instead.
///
/// Implements `Collector<E>` for every `E: From<PendingTransaction<N::TransactionResponse>>`.
/// Worth it on chains with a public mempool, not on sequencer chains.
pub struct MempoolCollector<N: Network = Ethereum> {
    name: String,
    source: ProviderSource<N>,
    max_in_flight: usize,
    seen: Arc<Mutex<Seen>>,
    subscription: MempoolSubscription,
    silence_timeout: Option<Duration>,
}

impl<N: Network> fmt::Debug for MempoolCollector<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MempoolCollector")
            .field("name", &self.name)
            .field("source", &self.source)
            .field("max_in_flight", &self.max_in_flight)
            .field("subscription", &self.subscription)
            .field("silence_timeout", &self.silence_timeout)
            .finish_non_exhaustive()
    }
}

const DEFAULT_SEEN: NonZeroUsize = NonZeroUsize::new(65_536).expect("non-zero");

const DEFAULT_ALCHEMY_SILENCE: Duration = Duration::from_secs(300);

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
            subscription: MempoolSubscription::Standard,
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

    /// Selects what is subscribed, default [`MempoolSubscription::Standard`].
    pub fn subscription(mut self, subscription: MempoolSubscription) -> Self {
        self.subscription = subscription;
        self
    }

    /// Ends the stream with an error, so that the engine reconnects, when no subscription sends
    /// anything for `limit`. By default off for
    /// [`MempoolSubscription::Standard`] and 5 minutes for [`MempoolSubscription::Alchemy`].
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
        let default_silence = match self.subscription {
            MempoolSubscription::Standard => None,
            MempoolSubscription::Alchemy(_) => Some(DEFAULT_ALCHEMY_SILENCE),
        };
        let session = Session::open(
            self.source.connect().await?,
            Arc::clone(&self.seen),
            self.max_in_flight,
            self.subscription.clone(),
            self.silence_timeout.or(default_silence),
        )
        .await?;

        Ok(stream::unfold(Some(session), Session::step)
            .filter_map(|step| async move { step.transpose() })
            .map(|step| step.map(|transaction| Item::event(E::from(transaction)))))
    }
}
