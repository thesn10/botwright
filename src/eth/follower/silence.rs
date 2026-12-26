//! Waits for the next head of a `Follower`, and asks the node when none arrives in time.

use std::time::Duration;

use futures::StreamExt;
use tokio::time::timeout;

use super::super::alloy::consensus::BlockHeader;
use super::super::alloy::network::Network;
use super::{Follower, latest_header};
use crate::CollectorError;

/// Delay tolerated on top of the block time, for an answer and for a head the node already has.
const SLACK: Duration = Duration::from_secs(3);

impl<N: Network> Follower<N> {
    /// The next subscribed head, `None` once the subscription ended.
    pub(super) async fn next_head(&mut self) -> Result<Option<N::HeaderResponse>, CollectorError> {
        loop {
            let Some(heads) = self.heads.as_mut() else {
                return Ok(None);
            };
            let Some(block_time) = self.opts.block_time else {
                return Ok(heads.next().await);
            };
            if let Ok(head) = timeout(block_time.saturating_add(SLACK), heads.next()).await {
                return Ok(head);
            }

            let latest = self.probe().await?.number();
            let tracked = self.tip().map(|tip| tip.number);
            let Some(ours) = tracked.or(self.probed) else {
                self.probed = Some(latest);
                continue;
            };
            if latest <= ours {
                continue;
            }

            // A load balancer may answer from a node ahead of the subscribed one
            let Some(heads) = self.heads.as_mut() else {
                return Ok(None);
            };
            return timeout(SLACK, heads.next()).await.map_err(|_| {
                CollectorError::protocol(format!(
                    "newHeads silent after block {ours}, the node is at {latest}"
                ))
            });
        }
    }

    /// The latest header, with a time limit once the block time is known.
    pub(super) async fn probe(&mut self) -> Result<N::HeaderResponse, CollectorError> {
        let request = latest_header(&self.provider);
        if self.opts.block_time.is_none() {
            return request.await;
        }
        timeout(SLACK, request)
            .await
            .map_err(|_| CollectorError::protocol("latest block request timed out"))?
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::channel::mpsc::{UnboundedSender, unbounded};
    use serde_json::{Value, json};

    use super::super::super::alloy::network::Ethereum;
    use super::super::super::alloy::providers::{Provider, ProviderBuilder};
    use super::super::super::alloy::rpc::types::Header;
    use super::super::super::alloy::transports::mock::Asserter;
    use super::super::{ChainOpts, Follower, Recent};
    use crate::CollectorError;

    const BLOCK_TIME: Duration = Duration::from_secs(2);

    fn header(number: u64) -> Header {
        let mut header: Header = Header {
            hash: super::super::B256::with_last_byte(number as u8),
            ..Default::default()
        };
        header.inner.number = number;
        header.inner.parent_hash = super::super::B256::with_last_byte(number as u8 - 1);
        header
    }

    fn block(number: u64) -> Value {
        let mut block = json!(header(number));
        block["transactions"] = json!([]);
        block["uncles"] = json!([]);
        block
    }

    async fn follower(
        node: &Asserter,
        block_time: Option<Duration>,
    ) -> (Follower<Ethereum>, UnboundedSender<Header>) {
        let provider = ProviderBuilder::new()
            .connect_mocked_client(node.clone())
            .erased();
        let opts = ChainOpts {
            heads: super::super::Heads::Poll,
            block_time,
            ..ChainOpts::default()
        };
        let mut follower = Follower::start(provider, opts, Recent::default(), None)
            .await
            .unwrap();
        let (heads, subscription) = unbounded();
        follower.heads = Some(Box::pin(subscription));
        follower.poll = None;
        (follower, heads)
    }

    async fn next_number(
        follower: &mut Follower<Ethereum>,
        limit: Duration,
    ) -> Option<Result<u64, CollectorError>> {
        let item = tokio::time::timeout(limit, follower.next_item())
            .await
            .ok()?;
        Some(item.map(|item| match item {
            Some(crate::Item::Event { cursor, .. }) => cursor.unwrap().number,
            other => panic!("unexpected {other:?}"),
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn silent_subscription_ends_the_stream() {
        let node = Asserter::new();
        let (mut follower, heads) = follower(&node, Some(BLOCK_TIME)).await;
        heads.unbounded_send(header(100)).unwrap();
        assert_eq!(
            next_number(&mut follower, BLOCK_TIME)
                .await
                .unwrap()
                .unwrap(),
            100
        );

        node.push_success(&block(101));
        let started = tokio::time::Instant::now();
        let end = next_number(&mut follower, Duration::from_secs(60))
            .await
            .unwrap();

        assert!(matches!(end, Err(CollectorError::Protocol(_))), "{end:?}");
        assert_eq!(started.elapsed(), Duration::from_secs(8));
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_chain_keeps_the_stream() {
        let node = Asserter::new();
        let (mut follower, heads) = follower(&node, Some(BLOCK_TIME)).await;
        heads.unbounded_send(header(100)).unwrap();
        next_number(&mut follower, BLOCK_TIME)
            .await
            .unwrap()
            .unwrap();

        // Same head, then a node behind ours
        node.push_success(&block(100));
        node.push_success(&block(99));
        assert!(
            next_number(&mut follower, Duration::from_secs(14))
                .await
                .is_none()
        );
        assert!(node.read_q().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn node_briefly_ahead_keeps_the_stream() {
        let node = Asserter::new();
        let (mut follower, heads) = follower(&node, Some(BLOCK_TIME)).await;
        heads.unbounded_send(header(100)).unwrap();
        next_number(&mut follower, BLOCK_TIME)
            .await
            .unwrap()
            .unwrap();

        node.push_success(&block(101));
        let late = async {
            tokio::time::sleep(Duration::from_secs(7)).await;
            heads.unbounded_send(header(101)).unwrap();
        };
        let (next, ()) = tokio::join!(next_number(&mut follower, Duration::from_secs(60)), late);

        assert_eq!(next.unwrap().unwrap(), 101);
    }

    #[tokio::test(start_paused = true)]
    async fn subscription_silent_from_the_start_ends_once_the_node_moves() {
        let node = Asserter::new();
        let (mut follower, _heads) = follower(&node, Some(BLOCK_TIME)).await;

        node.push_success(&block(100));
        node.push_success(&block(101));
        let end = next_number(&mut follower, Duration::from_secs(60))
            .await
            .unwrap();

        assert!(matches!(end, Err(CollectorError::Protocol(_))), "{end:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn failed_probe_ends_the_stream() {
        let node = Asserter::new();
        let (mut follower, _heads) = follower(&node, Some(BLOCK_TIME)).await;

        node.push_failure_msg("gone");
        let end = next_number(&mut follower, Duration::from_secs(60))
            .await
            .unwrap();

        assert!(matches!(end, Err(CollectorError::Transport(_))), "{end:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn without_block_time_the_node_is_never_asked() {
        let node = Asserter::new();
        let (mut follower, _heads) = follower(&node, None).await;

        node.push_success(&block(101));
        assert!(
            next_number(&mut follower, Duration::from_secs(3600))
                .await
                .is_none()
        );
        assert_eq!(node.read_q().len(), 1);
    }
}
