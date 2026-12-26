//! Tokens and keys in URLs must not reach error texts or `Debug` output.
#![cfg(any(feature = "bundles", feature = "telegram"))]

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
