//! Compares the Alchemy-filtered mempool subscription with loading every pending hash, and both
//! with the landed blocks.
//!
//! ```sh
//! RPC_WS=wss://eth-mainnet.g.alchemy.com/v2/$KEY ADDRESSES=0xabc…,0xdef… \
//!     cargo run --release --example mempool_compare --features mempool
//! ```
//!
//! Runs for `MINUTES` (default 30) and until `MIN_LANDED` (default 60) matching transactions landed.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use botwright::eth::alloy::consensus::Transaction as _;
use botwright::eth::alloy::network::TransactionResponse;
use botwright::eth::{
    Address, Block, BlockCollector, ChainEvent, FullBlockCollector, Provider, ProviderBuilder,
    TxHash,
};
use botwright::{BoxError, Collector, Item};
use futures::{StreamExt, TryStreamExt, future, stream};
use serde_json::{Value, json};
use tokio::time::Instant;

/// Transactions first seen this close to the start or the end are not judged.
const MARGIN: Duration = Duration::from_secs(60);

enum Observed {
    Filtered(TxHash),
    Hashed(TxHash),
    Null,
    Landed(Vec<TxHash>),
}

#[derive(Default)]
struct Tally {
    filtered: HashMap<TxHash, Instant>,
    hashed: HashMap<TxHash, Instant>,
    landed: HashMap<TxHash, Instant>,
    nulls: u64,
}

impl Tally {
    fn record(mut self, observed: Observed) -> Self {
        let now = Instant::now();
        match observed {
            Observed::Filtered(hash) => {
                self.filtered.entry(hash).or_insert(now);
            }
            Observed::Hashed(hash) => {
                self.hashed.entry(hash).or_insert(now);
            }
            Observed::Null => self.nulls += 1,
            Observed::Landed(hashes) => self
                .landed
                .extend(hashes.into_iter().map(|hash| (hash, now))),
        }
        self
    }

    fn report(&self, start: Instant) {
        let window = start + MARGIN..Instant::now() - MARGIN;
        let judged = |seen: &HashMap<TxHash, Instant>| -> HashSet<TxHash> {
            seen.iter()
                .filter(|(_, at)| window.contains(at))
                .map(|(hash, _)| *hash)
                .collect()
        };
        let (filtered, hashed, landed) = (
            judged(&self.filtered),
            judged(&self.hashed),
            judged(&self.landed),
        );
        let missed_by_filter = hashed
            .iter()
            .filter(|hash| !self.filtered.contains_key(*hash))
            .count();
        let missed_by_hashes = filtered
            .iter()
            .filter(|hash| !self.hashed.contains_key(*hash))
            .count();

        // Positive means the filtered subscription was later
        let delays: Vec<f64> = self
            .filtered
            .iter()
            .filter(|(hash, _)| filtered.contains(*hash))
            .filter_map(|(hash, at)| {
                let other = self.hashed.get(hash)?;
                Some(
                    at.saturating_duration_since(*other).as_secs_f64()
                        - other.saturating_duration_since(*at).as_secs_f64(),
                )
            })
            .collect();
        let late = delays.iter().filter(|delay| **delay > 0.0).count();
        let mean_ms = 1000.0 * delays.iter().sum::<f64>() / delays.len().max(1) as f64;

        let unseen = |seen: &HashMap<TxHash, Instant>| {
            landed
                .iter()
                .filter(|hash| !seen.contains_key(*hash))
                .count()
        };
        let unseen_by_both = landed
            .iter()
            .filter(|hash| !self.filtered.contains_key(*hash) && !self.hashed.contains_key(*hash))
            .count();

        println!(
            "delivered: filtered {}, hashes {}",
            filtered.len(),
            hashed.len()
        );
        println!("missed by the filter but delivered by hashes: {missed_by_filter}");
        println!("missed by hashes but delivered by the filter: {missed_by_hashes}");
        println!(
            "filter later than hashes: {late} of {}, mean delay {mean_ms:.1} ms",
            delays.len()
        );
        println!("`null` answers (all pending transactions): {}", self.nulls);
        println!(
            "landed: {}, not seen by the filter {}, by hashes {}, by both (private or missed) {unseen_by_both}",
            landed.len(),
            unseen(&self.filtered),
            unseen(&self.hashed),
        );
    }
}

fn matching(block: &Block, watched: &HashSet<Address>) -> Vec<TxHash> {
    block
        .transactions
        .txns()
        .filter(|tx| (**tx).to().is_some_and(|to| watched.contains(&to)))
        .map(|tx| tx.tx_hash())
        .collect()
}

fn env_number(name: &str, default: u64) -> Result<u64, BoxError> {
    match std::env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(_) => Ok(default),
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    tracing_subscriber::fmt().with_env_filter("warn").init();
    let url = std::env::var("RPC_WS")?;
    let addresses: Vec<Address> = std::env::var("ADDRESSES")?
        .split(',')
        .map(|address| address.trim().parse())
        .collect::<Result<_, _>>()?;
    let watched: HashSet<Address> = addresses.iter().copied().collect();
    let duration = Duration::from_secs(60 * env_number("MINUTES", 30)?);
    let min_landed = env_number("MIN_LANDED", 60)? as usize;
    let provider = ProviderBuilder::new().connect(&url).await?;

    let filtered = stream::iter(addresses.chunks(1000))
        .then(|chunk| {
            let filter = json!({ "toAddress": chunk, "hashesOnly": false });
            provider
                .subscribe::<_, Value>(("alchemy_pendingTransactions", filter))
                .channel_size(4096)
                .into_future()
        })
        .map_ok(|subscription| subscription.into_stream())
        .try_collect::<Vec<_>>()
        .await?;
    let filtered = stream::select_all(filtered).filter_map(|value| {
        let hash = value["hash"].as_str().and_then(|hash| hash.parse().ok());
        future::ready(hash.map(Observed::Filtered))
    });

    let hashed = provider
        .subscribe_pending_transactions()
        .channel_size(4096)
        .await?
        .into_stream()
        .map(|hash| {
            let provider = provider.clone();
            async move { provider.get_transaction_by_hash(hash).await }
        })
        .buffer_unordered(256)
        .filter_map(|loaded| {
            let observed = match loaded {
                Ok(Some(tx)) => tx
                    .to()
                    .is_some_and(|to| watched.contains(&to))
                    .then(|| Observed::Hashed(tx.tx_hash())),
                Ok(None) => Some(Observed::Null),
                Err(err) => {
                    tracing::warn!(%err, "loading failed");
                    None
                }
            };
            future::ready(observed)
        });

    let blocks = FullBlockCollector::new(BlockCollector::ws("blocks", url));
    let landed = Collector::<ChainEvent<Block>>::connect(&blocks, None)
        .await?
        .into_stream()
        .try_filter_map(|item| {
            let observed = match item {
                Item::Event {
                    event: ChainEvent::Block(block),
                    ..
                } => Some(Observed::Landed(matching(&block, &watched))),
                _ => None,
            };
            future::ok(observed)
        });

    let start = Instant::now();
    let pending = stream::select(filtered.boxed(), hashed.boxed()).map(Ok);
    let observed = stream::select(pending, landed.boxed());

    // `Err` carries the finished tally out of the fold
    let finished = observed
        .map_err(Err)
        .try_fold(Tally::default(), |tally, observed| {
            let tally = tally.record(observed);
            let done = start.elapsed() >= duration && tally.landed.len() >= min_landed;
            future::ready(if done { Err(Ok(tally)) } else { Ok(tally) })
        })
        .await;
    match finished {
        Err(Ok(tally)) => tally.report(start),
        Err(Err(err)) => return Err(err.into()),
        Ok(_) => return Err("a subscription ended early".into()),
    }
    Ok(())
}
