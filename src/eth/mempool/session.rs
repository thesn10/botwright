//! One connection of the mempool collector: opens and closes subscriptions and merges them.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{self, BoxStream, SelectAll};
use futures::{StreamExt, TryStreamExt, future};
use lru::LruCache;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use super::super::alloy::network::{Network, TransactionResponse};
use super::super::alloy::primitives::{Address, B256, TxHash};
use super::super::alloy::providers::{DynProvider, Provider};
use super::super::alloy::transports::TransportResult;
use super::super::redact::redact;
use super::super::transport;
use super::PendingTransaction;
use crate::CollectorError;

/// Recently seen hashes; `true` once the transaction was delivered.
pub(super) type Seen = LruCache<TxHash, bool>;

/// Alchemy's limit of `toAddress` entries per subscription.
const MAX_ADDRESSES: usize = 1000;

/// Notifications buffered while a switch of subscriptions is waiting for the node.
const HASH_BUFFER: usize = 4096;
const FULL_BUFFER: usize = 1024;

type Transaction<N> = PendingTransaction<<N as Network>::TransactionResponse>;

#[derive(Clone, PartialEq)]
enum Source {
    Hashes,
    AlchemyTo(Vec<Address>),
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

pub(super) struct Session<N: Network> {
    provider: DynProvider<N>,
    seen: Arc<Mutex<Seen>>,
    max_in_flight: usize,
    addresses: Option<watch::Receiver<Vec<Address>>>,
    filtering: bool,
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
        addresses: Option<watch::Receiver<Vec<Address>>>,
        silence: Option<Duration>,
    ) -> Result<Self, CollectorError> {
        let mut session = Self {
            provider,
            seen,
            max_in_flight,
            filtering: addresses.is_some(),
            addresses,
            silence,
            heard: Instant::now(),
            live: Vec::new(),
            opened: 0,
            arrivals: SelectAll::new(),
        };

        session.follow_addresses().await?;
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

        tokio::select! {
            changed = changed(&mut session.addresses) => {
                // A dropped sender freezes the last list
                if changed.is_err() {
                    session.addresses = None;
                } else if let Err(err) = session.follow_addresses().await {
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

    /// Switches to the subscriptions the current address list asks for.
    async fn follow_addresses(&mut self) -> Result<(), CollectorError> {
        let wanted = self.wanted();
        let switched = match self.switch_to(wanted).await {
            Err(err) if err.as_error_resp().is_some() && self.filtering => {
                let err = redact(err);
                tracing::warn!(error = %err, "filtered subscription rejected, using all pending hashes");
                self.switch_to(vec![Source::Hashes]).await
            }
            switched => switched,
        };
        switched.map_err(transport)
    }

    fn wanted(&mut self) -> Vec<Source> {
        let mut list = self
            .addresses
            .as_mut()
            .map(|addresses| addresses.borrow_and_update().clone())
            .unwrap_or_default();
        list.sort_unstable();
        list.dedup();

        if list.is_empty() {
            return vec![Source::Hashes];
        }
        list.chunks(MAX_ADDRESSES)
            .map(|chunk| Source::AlchemyTo(chunk.to_vec()))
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
        let (id, arrivals) = match &source {
            Source::Hashes => self.subscribe_hashes().await?,
            Source::AlchemyTo(addresses) => self.subscribe_alchemy(addresses).await?,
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

    async fn subscribe_hashes(
        &mut self,
    ) -> TransportResult<(B256, BoxStream<'static, Arrival<Transaction<N>>>)> {
        let request = self.provider.subscribe_pending_transactions();
        let subscription = if self.filtering {
            request.channel_size(HASH_BUFFER).await?
        } else {
            request.await?
        };
        let id = *subscription.local_id();

        let provider = self.provider.clone();
        let seen = Arc::clone(&self.seen);
        let delivered = Arc::clone(&self.seen);
        let arrivals = subscription
            .into_stream()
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
            });
        Ok((id, arrivals.boxed()))
    }

    async fn subscribe_alchemy(
        &mut self,
        addresses: &[Address],
    ) -> TransportResult<(B256, BoxStream<'static, Arrival<Transaction<N>>>)> {
        let filter = json!({ "toAddress": addresses, "hashesOnly": false });
        let subscription = self
            .provider
            .subscribe::<_, Value>(("alchemy_pendingTransactions", filter))
            .channel_size(FULL_BUFFER)
            .await?;
        let id = *subscription.local_id();

        let seen = Arc::clone(&self.seen);
        let arrivals = subscription.into_stream().map(move |value| {
            let fresh = decode::<N>(value).filter(|tx| first_delivery(&seen, tx.hash));
            Arrival::Heard(fresh)
        });
        Ok((id, arrivals.boxed()))
    }
}

/// Resolves when the sender published a new list, never without a list.
async fn changed(
    addresses: &mut Option<watch::Receiver<Vec<Address>>>,
) -> Result<(), watch::error::RecvError> {
    match addresses {
        Some(addresses) => addresses.changed().await,
        None => future::pending().await,
    }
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
