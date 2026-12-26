//! Tokens and keys in URLs must not reach error texts or `Debug` output.
#![cfg(any(feature = "evm-alloy1", feature = "evm-alloy2", feature = "telegram"))]

use std::error::Error;
use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const SECRET: &str = "hunter2";

async fn closed_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    listener.local_addr().expect("addr")
}

/// Answers one request with `status` and `body`.
async fn server(status: &str, body: &str) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let _ = socket.read(&mut [0; 4096]).await.expect("read");
        socket.write_all(response.as_bytes()).await.expect("write");
        let _ = tokio::io::copy(&mut socket, &mut tokio::io::sink()).await;
    });
    addr
}

/// Display and `Debug` of the error and of everything in its source chain.
fn rendered(err: &(dyn Error + 'static)) -> String {
    std::iter::successors(Some(err), |err| (*err).source())
        .map(|err| format!("{err}\n{err:?}\n"))
        .collect()
}

#[cfg(feature = "bundles")]
mod bundles {
    use std::sync::Arc;

    use botwright::Executor;
    use botwright::eth::alloy::signers::local::PrivateKeySigner;
    use botwright::eth::{Bundle, BundleAction, BundleExecutor};

    use super::*;

    struct SendBundle;

    impl BundleAction for SendBundle {
        fn bundle(&self) -> Option<Bundle> {
            Some(Bundle::new(Vec::new(), 1))
        }
    }

    fn url(addr: SocketAddr) -> String {
        format!("http://user:{SECRET}@{addr}/{SECRET}?key={SECRET}#{SECRET}")
    }

    fn executor(url: &str) -> BundleExecutor {
        BundleExecutor::new("bundles", PrivateKeySigner::random()).builder(url)
    }

    async fn error_of(url: &str) -> String {
        let err = executor(url)
            .execute(Arc::new(SendBundle))
            .await
            .expect_err("rejected");
        rendered(&*err)
    }

    async fn assert_redacted(addr: SocketAddr, reason: &str) {
        let text = error_of(&url(addr)).await;
        assert!(!text.contains(SECRET), "{text}");
        assert!(text.contains(&format!("http://{addr}: {reason}")), "{text}");
    }

    #[tokio::test]
    async fn connection_error_names_only_the_host() {
        assert_redacted(closed_port().await, "error sending request").await;
    }

    #[tokio::test]
    async fn unreadable_response_names_only_the_host() {
        let addr = server("200 OK", "not json").await;
        assert_redacted(addr, "error decoding response body").await;
    }

    #[tokio::test]
    async fn rpc_error_names_only_the_host() {
        let addr = server("200 OK", r#"{"error":"nope"}"#).await;
        assert_redacted(addr, r#""nope""#).await;
    }

    #[tokio::test]
    async fn http_status_names_only_the_host() {
        let addr = server("500 Internal Server Error", "{}").await;
        assert_redacted(addr, "HTTP 500").await;
    }

    #[tokio::test]
    async fn unusable_url_is_not_echoed() {
        let urls = [
            format!("{SECRET} is no url"),
            format!("http://[{SECRET}"),
            format!("localhost:8545/{SECRET}"),
            format!("{SECRET}://host/path"),
        ];
        let texts = futures::future::join_all(
            urls.iter()
                .map(|url| async move { format!("{}{:?}", error_of(url).await, executor(url)) }),
        )
        .await;
        texts
            .iter()
            .for_each(|text| assert!(!text.contains(SECRET), "{text}"));
    }

    #[tokio::test]
    async fn debug_shows_only_the_host() {
        let addr = closed_port().await;
        let text = format!("{:?}", executor(&url(addr)));
        assert!(!text.contains(SECRET), "{text}");
        assert!(text.contains(&format!("\"http://{addr}\"")), "{text}");
    }
}

#[cfg(feature = "telegram")]
mod telegram {
    use botwright::notify::{Notification, NotificationSink, TelegramNotifier};

    use super::*;

    fn notifier(addr: SocketAddr) -> TelegramNotifier {
        TelegramNotifier::new(SECRET, "@chat")
            .endpoint(format!("http://{addr}/bot{SECRET}/sendMessage"))
    }

    async fn assert_redacted(addr: SocketAddr, reason: &str) {
        let err = notifier(addr)
            .send(vec![Notification::info("t", "b")])
            .await
            .expect_err("failed");
        let text = rendered(&*err);
        assert!(!text.contains(SECRET), "{text}");
        assert!(text.contains(reason), "{text}");
    }

    #[tokio::test]
    async fn connection_error_hides_the_token() {
        assert_redacted(closed_port().await, "error sending request").await;
    }

    #[tokio::test]
    async fn unreadable_response_hides_the_token() {
        let addr = server("200 OK", "not json").await;
        assert_redacted(addr, "error decoding response body").await;
    }

    #[test]
    fn debug_hides_the_token() {
        let text = format!("{:?}", notifier(SocketAddr::from(([127, 0, 0, 1], 1))));
        assert!(!text.contains(SECRET), "{text}");
    }
}

#[cfg(any(feature = "evm-alloy1", feature = "evm-alloy2"))]
mod evm {
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use botwright::eth::alloy::signers::local::PrivateKeySigner;
    use botwright::eth::{
        Address, BlockCollector, Bytes, ChainEvent, DynProvider, Ethereum, Filter, Header,
        LogBackfill, Provider, ProviderBuilder, ProviderSource, RawTransactionAction,
        RawTransactionExecutor, RpcBackfill, TransactionAction, TransactionExecutor,
        TransactionRequest, TxFeedback,
    };
    use botwright::{ChannelCollector, Collector, Executor, Item};
    use futures::TryStreamExt;

    use super::*;

    struct Raw;

    impl RawTransactionAction for Raw {
        fn raw_transaction(&self) -> Option<Bytes> {
            Some(Bytes::from_static(&[2]))
        }
    }

    struct Unfilled;

    impl TransactionAction for Unfilled {
        fn transaction(&self) -> Option<TransactionRequest> {
            Some(TransactionRequest::default())
        }
    }

    /// Needs no RPC call to be filled.
    struct Filled;

    impl TransactionAction for Filled {
        fn transaction(&self) -> Option<TransactionRequest> {
            Some(TransactionRequest {
                chain_id: Some(1),
                nonce: Some(0),
                gas: Some(21_000),
                max_fee_per_gas: Some(1),
                max_priority_fee_per_gas: Some(1),
                to: Some(Address::ZERO.into()),
                ..Default::default()
            })
        }
    }

    /// Collects what botwright itself logs on this thread.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            Write::write(&mut *self.0.lock().expect("lock"), bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Logs {
        fn capture(&self) -> tracing::subscriber::DefaultGuard {
            let logs = self.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_env_filter("botwright=debug")
                .with_ansi(false)
                .with_writer(move || logs.clone())
                .finish();
            tracing::subscriber::set_default(subscriber)
        }

        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().expect("lock")).into_owned()
        }
    }

    fn url(scheme: &str, addr: SocketAddr) -> String {
        format!("{scheme}://user:{SECRET}@{addr}/{SECRET}?key={SECRET}#{SECRET}")
    }

    fn provider(addr: SocketAddr) -> DynProvider {
        let url = url("http", addr).parse().expect("url");
        ProviderBuilder::new().connect_http(url).erased()
    }

    fn assert_redacted(text: &str, addr: SocketAddr) {
        assert!(!text.contains(SECRET), "{text}");
        assert!(text.contains(&addr.to_string()), "{text}");
    }

    /// alloy 2 drops the whole URL from its HTTP errors itself, host included.
    fn assert_rpc_redacted(text: &str, addr: SocketAddr) {
        assert!(!text.contains(SECRET), "{text}");
        assert!(
            cfg!(feature = "evm-alloy2") || text.contains(&addr.to_string()),
            "{text}"
        );
        assert!(text.contains("error sending request"), "{text}");
    }

    async fn failed_feedback(collector: &ChannelCollector<TxFeedback>) -> String {
        let stream = Collector::<TxFeedback>::connect(collector, None)
            .await
            .expect("connect");
        match Box::pin(stream.into_stream()).try_next().await {
            Ok(Some(Item::Event {
                event: TxFeedback::Failed { error, .. },
                ..
            })) => error,
            _ => panic!("no failure reported"),
        }
    }

    #[tokio::test]
    async fn send_failure_hides_the_url() {
        let addr = closed_port().await;
        let (collector, sender) = ChannelCollector::<TxFeedback>::new("feedback", 4);
        let executor = RawTransactionExecutor::new("raw", [url("http", addr).as_str()])
            .expect("url")
            .feedback(sender);

        let err = executor.execute(Arc::new(Raw)).await.expect_err("refused");

        assert_rpc_redacted(&rendered(&*err), addr);
        assert_rpc_redacted(&failed_feedback(&collector).await, addr);
    }

    #[tokio::test]
    async fn fill_failure_hides_the_url() {
        let addr = closed_port().await;
        let (collector, sender) = ChannelCollector::<TxFeedback>::new("feedback", 4);
        let url = url("http", addr);
        let executor = TransactionExecutor::new("tx", PrivateKeySigner::random(), &url)
            .expect("url")
            .feedback(sender);

        let err = executor
            .execute(Arc::new(Unfilled))
            .await
            .expect_err("refused");

        assert_rpc_redacted(&rendered(&*err), addr);
        assert_rpc_redacted(&failed_feedback(&collector).await, addr);
    }

    #[tokio::test]
    async fn receipt_failure_log_hides_the_url() {
        let logs = Logs::default();
        let _guard = logs.capture();
        let hash = "0".repeat(64);
        let body = format!(r#"{{"jsonrpc":"2.0","id":0,"result":"0x{hash}"}}"#);
        let addr = server("200 OK", &body).await;
        let url = url("http", addr);
        let executor = TransactionExecutor::new("tx", PrivateKeySigner::random(), &url)
            .expect("url")
            .receipt_timeout(Duration::from_secs(1), Duration::from_millis(10));

        executor.execute(Arc::new(Filled)).await.expect("sent");
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(
            logs.text().contains("receipt query failed"),
            "{}",
            logs.text()
        );
        assert_rpc_redacted(&logs.text(), addr);
    }

    #[test]
    fn invalid_url_is_not_echoed() {
        let url = format!("http://user:{SECRET}@host:99999/{SECRET}");
        let err = RawTransactionExecutor::new("raw", [url.as_str()]).expect_err("invalid");

        let text = rendered(&err);
        assert!(!text.contains(SECRET), "{text}");
        assert!(text.contains("invalid port number"), "{text}");
    }

    #[test]
    fn provider_source_debug_shows_only_the_host() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 1));
        let source = ProviderSource::<Ethereum>::ws(url("ws", addr));

        assert_redacted(&format!("{source:?}"), addr);
    }

    #[tokio::test]
    async fn websocket_connect_error_hides_the_url() {
        let addr = closed_port().await;
        let collector = BlockCollector::ws("blocks", url("ws", addr));

        let connected = Collector::<ChainEvent<Header>>::connect(&collector, None).await;

        let text = rendered(&connected.err().expect("refused"));
        assert!(!text.contains(SECRET), "{text}");
    }

    #[tokio::test]
    async fn collector_error_hides_the_url() {
        let logs = Logs::default();
        let _guard = logs.capture();
        let addr = closed_port().await;
        let collector = BlockCollector::new("blocks", provider(addr));

        let connected = Collector::<ChainEvent<Header>>::connect(&collector, None).await;
        let err = match connected {
            Ok(stream) => Box::pin(stream.into_stream()).try_next().await.err(),
            Err(err) => Some(err),
        };

        assert_redacted(&rendered(&err.expect("refused")), addr);
        assert!(!logs.text().contains(SECRET), "{}", logs.text());
    }

    #[tokio::test]
    async fn backfill_log_and_error_hide_the_url() {
        let logs = Logs::default();
        let _guard = logs.capture();
        let addr = closed_port().await;

        let err = RpcBackfill::default()
            .backfill(&provider(addr), &Filter::new(), 1, 1)
            .await
            .expect_err("refused");

        assert_rpc_redacted(&rendered(&err), addr);
        assert_rpc_redacted(&logs.text(), addr);
    }

    #[cfg(feature = "hypersync")]
    mod hypersync {
        use botwright::eth::HyperSyncBackfill;

        use super::*;

        fn backfill(addr: SocketAddr) -> HyperSyncBackfill {
            let client = hypersync_client::Client::builder()
                .url(url("http", addr))
                .api_token("00000000-0000-0000-0000-000000000000")
                .max_num_retries(0)
                .retry_base_ms(1)
                .retry_ceiling_ms(1)
                .build()
                .expect("client");
            HyperSyncBackfill::new(client)
        }

        #[test]
        fn debug_shows_only_the_host() {
            let addr = SocketAddr::from(([127, 0, 0, 1], 1));

            assert_redacted(&format!("{:?}", backfill(addr)), addr);
        }

        #[tokio::test]
        async fn error_hides_the_url() {
            let addr = closed_port().await;

            let err = LogBackfill::<Ethereum>::backfill(
                &backfill(addr),
                &provider(addr),
                &Filter::new(),
                1,
                1,
            )
            .await
            .expect_err("refused");

            assert_redacted(&rendered(&err), addr);
            assert!(rendered(&err).contains("error sending request"));
        }
    }
}
