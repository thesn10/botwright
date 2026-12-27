//! The subscription modes of the mempool collector and their options.

use tokio::sync::watch;

use super::super::alloy::primitives::Address;

/// What a [`MempoolCollector`](super::MempoolCollector) subscribes to.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub enum MempoolSubscription {
    /// `newPendingTransactions`, then `eth_getTransactionByHash` per hash; works on any node.
    #[default]
    Standard,
    /// Alchemy's `alchemy_pendingTransactions`.
    Alchemy(AlchemyPending),
}

/// A list of addresses, fixed (from a `Vec`) or updatable (from a `watch::Receiver`).
#[derive(Debug, Clone)]
pub struct AddressList(pub(super) watch::Receiver<Vec<Address>>);

impl From<watch::Receiver<Vec<Address>>> for AddressList {
    fn from(addresses: watch::Receiver<Vec<Address>>) -> Self {
        Self(addresses)
    }
}

impl From<Vec<Address>> for AddressList {
    fn from(addresses: Vec<Address>) -> Self {
        // Without a sender the list never changes
        Self(watch::channel(addresses).1)
    }
}

/// Options of Alchemy's `alchemy_pendingTransactions`.
///
/// A transaction matches when its sender is in [`from_addresses`](Self::from_addresses) **or** its
/// recipient is in [`to_addresses`](Self::to_addresses).
///
/// - Without either list, every pending transaction of the node is subscribed, unfiltered.
/// - With a list set but all set lists empty, the standard subscription is used until an address
///   arrives. An empty filter is never sent.
/// - An empty list next to a non-empty one adds nothing to the filter.
/// - More than 1000 addresses, counted over both lists, are split over several subscriptions.
/// - On a change the new subscriptions are opened before the old ones are closed.
/// - If the node rejects a subscription, a warning is logged and the standard subscription is used
///   until the next change of a list or the next reconnect.
///
/// Use it with [`MempoolCollector::ws`](super::MempoolCollector::ws): alloy shares equal
/// subscriptions within one provider, so closing one here would also close it for other users of
/// a shared provider.
#[derive(Debug, Clone, Default)]
pub struct AlchemyPending {
    pub(super) from: Option<AddressList>,
    pub(super) to: Option<AddressList>,
    pub(super) hashes_only: bool,
}

impl AlchemyPending {
    /// Unfiltered, with full transaction bodies.
    pub fn new() -> Self {
        Self::default()
    }

    /// Senders to match (`fromAddress`).
    pub fn from_addresses(mut self, addresses: impl Into<AddressList>) -> Self {
        self.from = Some(addresses.into());
        self
    }

    /// Recipients to match (`toAddress`).
    pub fn to_addresses(mut self, addresses: impl Into<AddressList>) -> Self {
        self.to = Some(addresses.into());
        self
    }

    /// Receive hashes and load each with `eth_getTransactionByHash`, default `false`.
    pub fn hashes_only(mut self, hashes_only: bool) -> Self {
        self.hashes_only = hashes_only;
        self
    }
}
