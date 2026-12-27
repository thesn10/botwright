//! One connection of the mempool collector: opens and closes subscriptions and merges them.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{self, BoxStream, SelectAll};
use futures::{StreamExt, TryStreamExt, future};
use lru::LruCache;
use serde_json::{Map, Value, json};
use tokio::time::{Instant, sleep_until};

use super::super::alloy::network::{Network, TransactionResponse};
use super::super::alloy::primitives::{Address, B256, TxHash};
use super::super::alloy::providers::{DynProvider, Provider};
use super::super::alloy::transports::TransportResult;
use super::super::redact::redact;
use super::super::transport;
use super::{AddressList, AlchemyPending, MempoolSubscription, PendingTransaction};
use crate::CollectorError;

/// Recently seen hashes; `true` once the transaction was delivered.
pub(super) type Seen = LruCache<TxHash, bool>;

/// Alchemy's limit per subscription, counted over `fromAddress` and `toAddress` together.
const MAX_ADDRESSES: usize = 1000;

/// Notifications buffered while a switch of subscriptions is waiting for the node.
const HASH_BUFFER: usize = 4096;
const FULL_BUFFER: usize = 1024;

type Transaction<N> = PendingTransaction<<N as Network>::TransactionResponse>;

#[derive(Clone, PartialEq)]
enum Source {
    Hashes,
    Alchemy(Filter),
}

/// The address part of one Alchemy subscription.
#[derive(Clone, PartialEq, Default)]
struct Filter {
    from: Vec<Address>,
    to: Vec<Address>,
}

struct Subscribed {
    source: Source,
    id: B256,
    generation: u64,
}

enum Arrival<T> {
    /// A notification, with the transaction unless it was a duplicate or could not be loaded.
    Heard(Option<T>),
    /// The stream of the subscription with this generation ended.
    Closed(u64),
}

/// One side of the filter, so that both lists can be split together.
enum Entry {
    From(Address),
    To(Address),
}

type Arrivals<N> = BoxStream<'static, Arrival<Transaction<N>>>;

struct Opened<N: Network> {
    id: B256,
    arrivals: Arrivals<N>,
}

pub(super) struct Session<N: Network> {
    provider: DynProvider<N>,
    seen: Arc<Mutex<Seen>>,
    max_in_flight: usize,
    alchemy: Option<AlchemyPending>,
    silence: Option<Duration>,
    heard: Instant,
    live: Vec<Subscribed>,
    opened: u64,
    arrivals: SelectAll<BoxStream<'static, Arrival<Transaction<N>>>>,
}

impl<N: Network> Session<N> {
    pub(super) async fn open(
        provider: DynProvider<N>,
        seen: Arc<Mutex<Seen>>,
        max_in_flight: usize,
        subscription: MempoolSubscription,
        silence: Option<Duration>,
    ) -> Result<Self, CollectorError> {
        let mut session = Self {
            provider,
            seen,
            max_in_flight,
            alchemy: match subscription {
                MempoolSubscription::Standard => None,
                MempoolSubscription::Alchemy(alchemy) => Some(alchemy),
            },
            silence,
            heard: Instant::now(),
            live: Vec::new(),
            opened: 0,
            arrivals: SelectAll::new(),
        };

        session.follow_lists().await?;
        session.heard = Instant::now();
        Ok(session)
    }

    /// One wake-up of the collector stream; the session is gone after an error.
    pub(super) async fn step(
        session: Option<Self>,
    ) -> Option<(Result<Option<Transaction<N>>, CollectorError>, Option<Self>)> {
        let mut session = session?;
        let limit = session.silence;
        let deadline = limit.and_then(|limit| session.heard.checked_add(limit));

        let (from, to) = match &mut session.alchemy {
            Some(alchemy) => (alchemy.from.as_mut(), alchemy.to.as_mut()),
            None => (None, None),
        };

        tokio::select! {
            () = async { tokio::select! { () = changed(from) => {}, () = changed(to) => {} } } => {
                if let Err(err) = session.follow_lists().await {
                    return Some((Err(err), None));
                }
                Some((Ok(None), Some(session)))
            }
            arrival = session.arrivals.next() => match arrival? {
                Arrival::Heard(transaction) => {
                    session.heard = Instant::now();
                    Some((Ok(transaction), Some(session)))
                }
                // A subscription that is still wanted only ends with its connection
                Arrival::Closed(generation) => session
                    .live
                    .iter()
                    .all(|live| live.generation != generation)
                    .then(|| (Ok(None), Some(session))),
            },
            () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                let silent = limit.unwrap_or_default();
                let err = format!("mempool subscription silent for {silent:?}");
                Some((Err(CollectorError::protocol(err)), None))
            }
        }
    }

    /// Switches to the subscriptions the current address lists ask for.
    async fn follow_lists(&mut self) -> Result<(), CollectorError> {
        let wanted = self.wanted();
        let switched = match self.switch_to(wanted).await {
            Err(err) if err.as_error_resp().is_some() && self.alchemy.is_some() => {
                let err = redact(err);
                tracing::warn!(error = %err, "alchemy subscription rejected, using all pending hashes");
                self.switch_to(vec![Source::Hashes]).await
            }
            switched => switched,
        };
        switched.map_err(transport)
    }

    fn wanted(&mut self) -> Vec<Source> {
        let Some(alchemy) = &mut self.alchemy else {
            return vec![Source::Hashes];
        };
        if alchemy.from.is_none() && alchemy.to.is_none() {
            return vec![Source::Alchemy(Filter::default())];
        }

        let from = current(alchemy.from.as_mut()).into_iter().map(Entry::From);
        let to = current(alchemy.to.as_mut()).into_iter().map(Entry::To);
        let entries: Vec<Entry> = from.chain(to).collect();

        if entries.is_empty() {
            return vec![Source::Hashes];
        }
        // The lists match with OR, so any split into subscriptions matches the same transactions
        entries
            .chunks(MAX_ADDRESSES)
            .map(|chunk| Source::Alchemy(Filter::of(chunk)))
            .collect()
    }

    /// Opens what is missing before closing what is no longer wanted.
    async fn switch_to(&mut self, wanted: Vec<Source>) -> TransportResult<()> {
        // Equal requests share one id in alloy, so an unchanged subscription must stay open
        let missing: Vec<Source> = wanted
            .iter()
            .filter(|source| self.live.iter().all(|live| live.source != **source))
            .cloned()
            .collect();
        stream::iter(missing)
            .map(Ok)
            .try_fold(&mut *self, |session, source| async move {
                session.subscribe(source).await?;
                TransportResult::Ok(session)
            })
            .await?;

        let (kept, retired): (Vec<_>, Vec<_>) = std::mem::take(&mut self.live)
            .into_iter()
            .partition(|live| wanted.contains(&live.source));
        self.live = kept;

        // Unsubscribing ends the stream after its buffered notifications
        let provider = &self.provider;
        stream::iter(retired)
            .map(Ok)
            .try_for_each(|live| provider.unsubscribe(live.id))
            .await
    }

    async fn subscribe(&mut self, source: Source) -> TransportResult<()> {
        let generation = self.opened;
        let Opened { id, arrivals } = match &source {
            Source::Hashes => self.subscribe_hashes().await?,
            Source::Alchemy(filter) => self.subscribe_alchemy(filter).await?,
        };

        let closed = stream::once(future::ready(Arrival::Closed(generation)));
        self.arrivals.push(arrivals.chain(closed).boxed());
        self.live.push(Subscribed {
            source,
            id,
            generation,
        });
        self.opened += 1;
        Ok(())
    }

    async fn subscribe_hashes(&mut self) -> TransportResult<Opened<N>> {
        let request = self.provider.subscribe_pending_transactions();
        let subscription = if self.alchemy.is_some() {
            request.channel_size(HASH_BUFFER).await?
        } else {
            request.await?
        };
        let id = *subscription.local_id();

        let arrivals = self.load_all(subscription.into_stream().boxed());
        Ok(Opened { id, arrivals })
    }

    async fn subscribe_alchemy(&mut self, filter: &Filter) -> TransportResult<Opened<N>> {
        let hashes_only = self.alchemy.as_ref().is_some_and(|a| a.hashes_only);
        let params = ("alchemy_pendingTransactions", filter.params(hashes_only));

        if hashes_only {
            let subscription = self
                .provider
                .subscribe::<_, TxHash>(params)
                .channel_size(HASH_BUFFER)
                .await?;
            let id = *subscription.local_id();
            let arrivals = self.load_all(subscription.into_stream().boxed());
            return Ok(Opened { id, arrivals });
        }

        let subscription = self
            .provider
            .subscribe::<_, Value>(params)
            .channel_size(FULL_BUFFER)
            .await?;
        let id = *subscription.local_id();

        let seen = Arc::clone(&self.seen);
        let arrivals = subscription.into_stream().map(move |value| {
            let fresh = decode::<N>(value).filter(|tx| first_delivery(&seen, tx.hash));
            Arrival::Heard(fresh)
        });
        Ok(Opened {
            id,
            arrivals: arrivals.boxed(),
        })
    }

    /// Loads the transaction of every new hash.
    fn load_all(&self, hashes: BoxStream<'static, TxHash>) -> Arrivals<N> {
        let provider = self.provider.clone();
        let seen = Arc::clone(&self.seen);
        let delivered = Arc::clone(&self.seen);
        hashes
            .map(move |hash| {
                let fresh = first_sighting(&seen, hash);
                let provider = provider.clone();
                async move {
                    if fresh {
                        load(provider, hash).await
                    } else {
                        None
                    }
                }
            })
            .buffer_unordered(self.max_in_flight)
            .map(move |loaded| {
                Arrival::Heard(loaded.filter(|tx| first_delivery(&delivered, tx.hash)))
            })
            .boxed()
    }
}

impl Filter {
    fn of(entries: &[Entry]) -> Self {
        let from = entries.iter().filter_map(|entry| match entry {
            Entry::From(address) => Some(*address),
            Entry::To(_) => None,
        });
        let to = entries.iter().filter_map(|entry| match entry {
            Entry::To(address) => Some(*address),
            Entry::From(_) => None,
        });
        Self {
            from: from.collect(),
            to: to.collect(),
        }
    }

    /// An empty list is left out, Alchemy does not document what an empty array matches.
    fn params(&self, hashes_only: bool) -> Value {
        let lists = [("fromAddress", &self.from), ("toAddress", &self.to)];
        let mut params: Map<String, Value> = lists
            .into_iter()
            .filter(|(_, list)| !list.is_empty())
            .map(|(key, list)| (key.to_owned(), json!(list)))
            .collect();
        params.insert("hashesOnly".to_owned(), Value::Bool(hashes_only));
        Value::Object(params)
    }
}

/// The addresses of a list, sorted and without duplicates.
fn current(list: Option<&mut AddressList>) -> Vec<Address> {
    let mut addresses = list
        .map(|list| list.0.borrow_and_update().clone())
        .unwrap_or_default();
    addresses.sort_unstable();
    addresses.dedup();
    addresses
}

/// Resolves when a new list was published, never for a fixed or absent one.
async fn changed(list: Option<&mut AddressList>) {
    if let Some(list) = list
        && list.0.changed().await.is_ok()
    {
        return;
    }
    future::pending().await
}

fn first_sighting(seen: &Mutex<Seen>, hash: TxHash) -> bool {
    let mut seen = seen.lock().expect("lock");
    let fresh = seen.get(&hash).is_none();
    if fresh {
        seen.put(hash, false);
    }
    fresh
}

fn first_delivery(seen: &Mutex<Seen>, hash: TxHash) -> bool {
    seen.lock().expect("lock").put(hash, true) != Some(true)
}

async fn load<N: Network>(provider: DynProvider<N>, hash: TxHash) -> Option<Transaction<N>> {
    match provider.get_transaction_by_hash(hash).await {
        Ok(Some(transaction)) => Some(PendingTransaction { hash, transaction }),
        Ok(None) => {
            tracing::debug!(%hash, "pending transaction not found");
            None
        }
        Err(err) => {
            let err = redact(err);
            tracing::debug!(%hash, error = %err, "loading pending transaction failed");
            None
        }
    }
}

fn decode<N: Network>(value: Value) -> Option<Transaction<N>> {
    match serde_json::from_value::<N::TransactionResponse>(value) {
        Ok(transaction) => Some(PendingTransaction {
            hash: transaction.tx_hash(),
            transaction,
        }),
        Err(err) => {
            tracing::warn!(error = %err, "undecodable pending transaction");
            None
        }
    }
}
