use std::fmt;

use super::alloy::network::{Ethereum, Network};
use super::alloy::providers::{DynProvider, Identity, Provider, ProviderBuilder, WsConnect};
use super::alloy::pubsub::{ConnectionHandle, PubSubConnect};
use super::alloy::rpc::client::ClientBuilder;
use super::alloy::transports::{TransportErrorKind, TransportResult};
use super::redact::origin;
use super::transport;
use crate::CollectorError;

/// Where a collector gets its provider from on every (re)connect.
pub struct ProviderSource<N: Network = Ethereum>(Kind<N>);

enum Kind<N: Network> {
    Shared(DynProvider<N>),
    Ws(String),
}

impl<N: Network> Clone for ProviderSource<N> {
    fn clone(&self) -> Self {
        Self(match &self.0 {
            Kind::Shared(p) => Kind::Shared(p.clone()),
            Kind::Ws(url) => Kind::Ws(url.clone()),
        })
    }
}

impl<N: Network> fmt::Debug for ProviderSource<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Kind::Shared(_) => f.write_str("ProviderSource::Shared"),
            Kind::Ws(url) => f
                .debug_tuple("ProviderSource::Ws")
                .field(&origin(url))
                .finish(),
        }
    }
}

impl<N: Network> ProviderSource<N> {
    /// Reuses one provider for every connection.
    ///
    /// A WebSocket or IPC provider reconnects and resubscribes inside alloy, which loses
    /// subscription events without the collector noticing. `with_max_retries(0)` does not prevent
    /// this: alloy always tries once. Use [`ws`](Self::ws) for WebSocket subscriptions.
    pub fn shared(provider: impl Provider<N> + 'static) -> Self {
        Self(Kind::Shared(DynProvider::new(provider)))
    }

    /// Opens a new WebSocket connection on every connect. A broken connection is never
    /// re-established by alloy: the stream ends and the engine reconnects.
    pub fn ws(url: impl Into<String>) -> Self {
        Self(Kind::Ws(url.into()))
    }

    pub(crate) async fn connect(&self) -> Result<DynProvider<N>, CollectorError> {
        match &self.0 {
            Kind::Shared(p) => Ok(p.clone()),
            Kind::Ws(url) => {
                let client = ClientBuilder::default()
                    .pubsub(NoReconnect::new(WsConnect::new(url.clone())))
                    .await
                    .map_err(transport)?;
                let provider =
                    ProviderBuilder::<Identity, Identity, N>::default().connect_client(client);
                Ok(DynProvider::new(provider))
            }
        }
    }
}

/// A [`WsConnect`] that cannot reconnect, because alloy resubscribes without telling the stream.
///
/// A broken connection ends every subscription and fails every request. Pass it to
/// `ClientBuilder::pubsub`; [`ProviderSource::ws`] already uses it.
#[derive(Debug, Clone)]
pub struct NoReconnect(WsConnect);

impl NoReconnect {
    /// Wraps `ws` and sets its retries to zero.
    pub fn new(ws: WsConnect) -> Self {
        // The first refused reconnect has to shut the connection down
        Self(ws.with_max_retries(0))
    }
}

impl PubSubConnect for NoReconnect {
    fn is_local(&self) -> bool {
        self.0.is_local()
    }

    async fn connect(&self) -> TransportResult<ConnectionHandle> {
        self.0.connect().await
    }

    // alloy calls this at least once, whatever `max_retries` says
    async fn try_reconnect(&self) -> TransportResult<ConnectionHandle> {
        Err(TransportErrorKind::backend_gone())
    }
}
