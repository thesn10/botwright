//! WebSocket breaks against a local fake node, which serves the outage's logs only via `eth_getLogs`.

#![cfg(any(feature = "evm-alloy1", feature = "evm-alloy2"))]

use std::future::{Future, pending};
use std::pin::pin;
use std::time::Duration;

use botwright::eth::alloy::primitives::{Address, B256, LogData};
use botwright::eth::alloy::rpc::types::Log;
use botwright::eth::{BlockCollector, ChainEvent, Filter, LogCollector, LogCursor, LogEvent};
use botwright::{Collector, CollectorError, Item};
use futures::{Stream, StreamExt, TryStream, TryStreamExt, future, stream};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

/// Block of the log pushed before the outage, of the lost one, and of the one pushed after it.
const BEFORE: u64 = 100;
const LOST: u64 = 101;
const AFTER: u64 = 102;

const TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn logs_of_an_outage_arrive_when_the_node_is_back_at_once() {
    assert_eq!(blocks_after_outage(Redial::Accepted).await, [LOST, AFTER]);
}

#[tokio::test]
async fn logs_of_an_outage_arrive_when_the_first_redial_fails() {
    assert_eq!(blocks_after_outage(Redial::Refused).await, [LOST, AFTER]);
}

#[tokio::test]
async fn logs_of_an_outage_arrive_when_none_was_delivered_before() {
    let (url, cut) = start_node(Redial::Accepted, false).await;
    let collector = LogCollector::ws("logs", url, Filter::new());
    let live = connect(&collector, None).await;
    cut.send(()).unwrap();
    assert!(ends(live).await);

    let blocks: Vec<u64> = cursors(connect(&collector, None).await)
        .map(|cursor| cursor.block)
        .take(2)
        .take_until(tokio::time::sleep(TIMEOUT))
        .collect()
        .await;
    assert_eq!(blocks, [LOST, AFTER]);
}

#[tokio::test]
async fn block_stream_ends_when_the_connection_breaks() {
    let (url, cut) = start_node(Redial::Accepted, false).await;
    let collector = BlockCollector::ws("blocks", url);
    let live = Collector::<ChainEvent<_>>::connect(&collector, None)
        .await
        .unwrap();
    cut.send(()).unwrap();
    assert!(ends(live).await);
}

#[cfg(feature = "mempool")]
#[tokio::test]
async fn mempool_stream_ends_when_the_connection_breaks() {
    use botwright::eth::{MempoolCollector, PendingTransaction};

    let (url, cut) = start_node(Redial::Accepted, false).await;
    let collector = MempoolCollector::ws("mempool", url);
    let live = Collector::<PendingTransaction<_>>::connect(&collector, None)
        .await
        .unwrap();
    cut.send(()).unwrap();
    assert!(ends(live).await);
}

/// How the node answers the first connection attempt after the outage.
enum Redial {
    Accepted,
    Refused,
}

/// Blocks of the logs a collector delivers after its connection was cut, reconnecting it like the engine.
async fn blocks_after_outage(redial: Redial) -> Vec<u64> {
    // First log, then the outage
    let (url, cut) = start_node(redial, true).await;
    let collector = LogCollector::ws("logs", url, Filter::new());
    let mut live = Box::pin(cursors(connect(&collector, None).await));
    let last = live.next().await.unwrap();
    assert_eq!(last.block, BEFORE);
    cut.send(()).unwrap();

    // The engine reconnects from the cursor only once the stream ends
    let resumed = stream::once(connect(&collector, Some(last))).flat_map(cursors);

    live.chain(resumed)
        .map(|cursor| cursor.block)
        .take(2)
        .take_until(tokio::time::sleep(TIMEOUT))
        .collect()
        .await
}

/// Connects like the engine: again after a failed attempt.
async fn connect(
    collector: &LogCollector,
    resume: Option<LogCursor>,
) -> impl TryStream<Ok = Item<LogEvent, LogCursor>, Error = CollectorError> + Send + use<> {
    let attempts = stream::repeat(())
        .then(|()| Collector::<LogEvent>::connect(collector, resume))
        .filter_map(|attempt| future::ready(attempt.ok().map(|items| items.into_stream().boxed())));

    pin!(attempts).next().await.unwrap()
}

/// The cursor of every delivered log until the stream ends or fails.
fn cursors(
    items: impl TryStream<Ok = Item<LogEvent, LogCursor>, Error = CollectorError> + Send,
) -> impl Stream<Item = LogCursor> {
    items
        .into_stream()
        .take_while(|item| future::ready(item.is_ok()))
        .filter_map(|item| async move {
            match item {
                Ok(Item::Event { cursor, .. }) => cursor,
                _ => None,
            }
        })
}

/// Whether the stream ends or fails in time.
async fn ends(items: impl TryStream<Error = CollectorError>) -> bool {
    let drained = items
        .into_stream()
        .take_while(|item| future::ready(item.is_ok()))
        .for_each(|_| future::ready(()));
    tokio::time::timeout(TIMEOUT, drained).await.is_ok()
}

/// A node for one outage; `push` sends the newest log to each log subscription.
async fn start_node(redial: Redial, push: bool) -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (cut, outage) = oneshot::channel();
    tokio::spawn(node(listener, redial, push, outage));
    (url, cut)
}

/// Serves one connection until `outage`, then the next one with the chain two blocks further.
async fn node(listener: TcpListener, redial: Redial, push: bool, outage: oneshot::Receiver<()>) {
    let (first, _) = listener.accept().await.unwrap();
    serve(first, BEFORE, push, outage).await;

    if matches!(redial, Redial::Refused) {
        drop(listener.accept().await.unwrap());
    }

    let (second, _) = listener.accept().await.unwrap();
    serve(second, AFTER, push, pending::<()>()).await;
}

/// Answers JSON-RPC requests at `head` until `end`.
async fn serve(socket: TcpStream, head: u64, push: bool, end: impl Future) {
    let (sink, requests) = accept_async(socket).await.unwrap().split();

    let answers = requests
        .take_until(end)
        .try_filter_map(|message| async move { Ok(message.into_text().ok()) })
        .try_filter(|text| future::ready(!text.is_empty()))
        .map_ok(move |text| {
            let messages = answer(head, push, &serde_json::from_str(&text).unwrap());
            stream::iter(messages.into_iter().map(Ok))
        })
        .try_flatten();

    // The client may already be gone
    let _ = answers.forward(sink).await;
}

/// The response, and with `push` the log of the newest block after a log subscription.
fn answer(head: u64, push: bool, request: &Value) -> Vec<Message> {
    let params = &request["params"];
    let is_logs = params[0] == "logs";
    let result = match request["method"].as_str().unwrap() {
        "eth_subscribe" if is_logs => json!("0x2"),
        "eth_subscribe" => json!("0x1"),
        "eth_blockNumber" => json!(format!("{head:#x}")),
        "eth_getLogs" => json!(logs_between(&params[0])),
        method => panic!("unexpected request {method}"),
    };
    let response = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
    let pushed = (push && is_logs).then(|| {
        let params = json!({"subscription": "0x2", "result": log(head)});
        json!({"jsonrpc": "2.0", "method": "eth_subscription", "params": params})
    });

    std::iter::once(response)
        .chain(pushed)
        .map(|message| Message::text(message.to_string()))
        .collect()
}

fn logs_between(filter: &Value) -> Vec<Log> {
    let bound = |name: &str| {
        let hex = filter[name].as_str().unwrap().trim_start_matches("0x");
        u64::from_str_radix(hex, 16).unwrap()
    };
    let range = bound("fromBlock")..=bound("toBlock");

    [BEFORE, LOST, AFTER]
        .into_iter()
        .filter(|block| range.contains(block))
        .map(log)
        .collect()
}

/// The only log of `block`.
fn log(block: u64) -> Log {
    Log {
        inner: botwright::eth::alloy::primitives::Log {
            address: Address::ZERO,
            data: LogData::default(),
        },
        block_hash: Some(B256::with_last_byte(block as u8)),
        block_number: Some(block),
        transaction_hash: Some(B256::ZERO),
        transaction_index: Some(0),
        log_index: Some(0),
        ..Default::default()
    }
}
