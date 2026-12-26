//! WebSocket breaks against a local fake node, which serves the outage's logs only via `eth_getLogs`.

#![cfg(any(feature = "evm-alloy1", feature = "evm-alloy2"))]

use std::future::{Future, pending};
use std::pin::pin;
use std::time::Duration;

use botwright::eth::alloy::primitives::{Address, B256, LogData};
use botwright::eth::alloy::rpc::types::{Header, Log};
use botwright::eth::{BlockCollector, ChainEvent, Filter, LogCollector, LogCursor, LogEvent};
use botwright::{
    BoxError, Collector, CollectorError, CollectorOpts, Delivery, Engine, Envelope, ExecutorOpts,
    Item, NoopExecutor, Strategy, StrategyCtx,
};
use futures::{Stream, StreamExt, TryStream, TryStreamExt, future, stream};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

/// Block of the log pushed before the outage, of the lost one, and of the one pushed after it.
const BEFORE: u64 = 100;
const LOST: u64 = 101;
const AFTER: u64 = 102;

const TIMEOUT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(500);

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

/// Takes about 6 s: the silence check and the hanging request each run on the real clock.
#[tokio::test]
async fn engine_reconnects_a_silent_block_stream_without_losing_a_block() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        tokio::spawn(serve_heads(first, BEFORE, true));
        let (second, _) = listener.accept().await.unwrap();
        serve_heads(second, AFTER, false).await;
    });

    let (seen, mut blocks) = mpsc::unbounded_channel();
    let collector = BlockCollector::ws("blocks", url).block_time(Duration::from_millis(100));
    let engine = Engine::<ChainEvent<Header>, ()>::builder()
        .collector(collector, CollectorOpts::default())
        .strategy(Numbers(seen), |sub| sub.from("blocks", Delivery::default()))
        .executor(NoopExecutor::default(), ExecutorOpts::default())
        .build()
        .unwrap();
    tokio::spawn(engine.run());

    let numbers: Vec<u64> = stream::poll_fn(|cx| blocks.poll_recv(cx))
        .take(3)
        .take_until(tokio::time::sleep(Duration::from_secs(20)))
        .collect()
        .await;
    assert_eq!(numbers, [BEFORE, LOST, AFTER]);
}

struct Numbers(mpsc::UnboundedSender<u64>);

impl Strategy<ChainEvent<Header>, ()> for Numbers {
    fn name(&self) -> &str {
        "numbers"
    }

    async fn on_event(
        &mut self,
        envelope: &Envelope<ChainEvent<Header>>,
        _: &mut StrategyCtx<()>,
    ) -> Result<(), BoxError> {
        if let ChainEvent::Block(header) = &*envelope.event {
            let _ = self.0.send(header.inner.number);
        }
        Ok(())
    }
}

/// A node at `head` that never answers for the latest block; `push` sends one head.
async fn serve_heads(socket: TcpStream, head: u64, push: bool) {
    let (sink, requests) = accept_async(socket).await.unwrap().split();

    let answers = requests
        .try_filter_map(|message| async move { Ok(message.into_text().ok()) })
        .try_filter(|text| future::ready(!text.is_empty()))
        .map_ok(move |text| {
            let request: Value = serde_json::from_str(&text).unwrap();
            let params = &request["params"];
            let result = match request["method"].as_str().unwrap() {
                "eth_subscribe" => Some(json!("0x1")),
                "eth_blockNumber" => Some(json!(format!("{head:#x}"))),
                "eth_getBlockByNumber" if params[0] == "latest" => None,
                "eth_getBlockByNumber" => Some(block_json(number(&params[0]))),
                method => panic!("unexpected request {method}"),
            };
            let pushed =
                (push && params[0] == "newHeads").then(|| notification("0x1", json!(header(head))));
            let response = result
                .map(|result| json!({"jsonrpc": "2.0", "id": request["id"], "result": result}));
            let messages = response.into_iter().chain(pushed);
            stream::iter(messages.map(|message| Ok(Message::text(message.to_string()))))
        })
        .try_flatten();

    let _ = answers.forward(sink).await;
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

#[tokio::test]
async fn gap_waits_for_a_node_behind_the_cursor() {
    let resumed = resumed_items(&[LOST - 1]).await;
    assert_eq!(resumed, caught_up());
}

#[tokio::test]
async fn gap_survives_a_break_before_the_node_caught_up() {
    let resumed = resumed_items(&[LOST - 1, LOST - 1]).await;
    assert_eq!(resumed, caught_up());
}

#[tokio::test]
async fn node_at_the_cursor_reports_the_gap_once() {
    let resumed = resumed_items(&[AFTER]).await;
    assert_eq!(resumed, caught_up());
}

#[tokio::test]
async fn start_block_ahead_of_the_node_reports_the_gap_once_reached() {
    let (url, _cuts) = start_lagging_node(vec![LOST - 1]).await;
    let collector = LogCollector::ws("logs", url, Filter::new()).start_block(LOST);

    let items = quiet(connect(&collector, None).await).await;
    let filled: Vec<&Seen> = items
        .iter()
        .filter(|i| matches!(i, Seen::Filled(..)))
        .collect();
    assert_eq!(filled, [&Seen::Filled(LOST, AFTER)]);
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Seen {
    Log(u64, u64),
    Filled(u64, u64),
}

/// Everything after the first log of `LOST`: its second log, the next block, one report.
fn caught_up() -> Vec<Seen> {
    vec![
        Seen::Log(LOST, 1),
        Seen::Log(AFTER, 0),
        Seen::Filled(LOST, AFTER),
    ]
}

/// Sorted items of the last connection; every earlier one is cut after it went quiet.
async fn resumed_items(heads: &[u64]) -> Vec<Seen> {
    let all = std::iter::once(LOST).chain(heads.iter().copied()).collect();
    let (url, mut cuts) = start_lagging_node(all).await;
    let collector = LogCollector::ws("logs", url, Filter::new());
    let mut live = Box::pin(cursors(connect(&collector, None).await));
    let last = live.next().await.unwrap();
    cuts.remove(0).send(()).unwrap();
    assert_eq!(live.count().await, 0);

    // Connections before the last one deliver nothing and are cut while the node still lags
    let lagging = cuts.drain(..heads.len() - 1);
    stream::iter(lagging)
        .then(|cut| async {
            let items = connect(&collector, Some(last)).await;
            let mut items = Box::pin(items.into_stream());
            let early = tokio::time::timeout(QUIET, items.next()).await;
            assert!(early.is_err(), "nothing to deliver yet");
            cut.send(()).unwrap();
        })
        .count()
        .await;

    let mut items = quiet(connect(&collector, Some(last)).await).await;
    items.sort();
    items
}

/// Everything a stream delivers until it stays quiet.
async fn quiet(
    items: impl TryStream<Ok = Item<LogEvent, LogCursor>, Error = CollectorError> + Send,
) -> Vec<Seen> {
    stream::unfold(Box::pin(items.into_stream()), |mut items| async move {
        let item = tokio::time::timeout(QUIET, items.next()).await.ok()??;
        Some((seen(item.unwrap()), items))
    })
    .collect()
    .await
}

fn seen(item: Item<LogEvent, LogCursor>) -> Seen {
    match item {
        Item::Event {
            cursor: Some(cursor),
            ..
        } => Seen::Log(cursor.block, cursor.log_index),
        Item::GapFilled { from, to } => Seen::Filled(from, to),
        other => panic!("unexpected {other:?}"),
    }
}

/// One connection per entry of `heads`; a first one at `LOST` delivers the first log live.
async fn start_lagging_node(heads: Vec<u64>) -> (String, Vec<oneshot::Sender<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (cuts, ends): (Vec<_>, Vec<_>) = heads.iter().map(|_| oneshot::channel::<()>()).unzip();

    let count = heads.len();
    tokio::spawn(async move {
        stream::iter(heads.into_iter().zip(ends).enumerate())
            .then(|(nth, (head, end))| {
                let listener = &listener;
                async move {
                    let (socket, _) = listener.accept().await.unwrap();
                    let role = match nth {
                        0 if head == LOST => Role::Live,
                        _ if nth + 1 == count => Role::Advancing,
                        _ => Role::Stuck,
                    };
                    serve_lagging(socket, role, head, end).await;
                }
            })
            .count()
            .await;
    });
    (url, cuts)
}

/// What the node does once the logs are subscribed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Pushes the block and first log of `LOST`.
    Live,
    /// Stays at its head.
    Stuck,
    /// Moves on up to `AFTER`.
    Advancing,
}

async fn serve_lagging(socket: TcpStream, role: Role, head: u64, end: oneshot::Receiver<()>) {
    let (sink, requests) = accept_async(socket).await.unwrap().split();
    let mut node = LaggingNode {
        role,
        head,
        subscribed: false,
    };

    let answers = requests
        .take_until(end)
        .try_filter_map(|message| async move { Ok(message.into_text().ok()) })
        .try_filter(|text| future::ready(!text.is_empty()))
        .map_ok(move |text| {
            let messages = node.answer(&serde_json::from_str(&text).unwrap());
            stream::iter(messages.into_iter().map(Ok))
        })
        .try_flatten();

    let _ = answers.forward(sink).await;
}

struct LaggingNode {
    role: Role,
    head: u64,
    /// Set between the log subscription and the head request that follows it.
    subscribed: bool,
}

impl LaggingNode {
    fn answer(&mut self, request: &Value) -> Vec<Message> {
        let params = &request["params"];
        let method = request["method"].as_str().unwrap();
        let result = match method {
            "eth_subscribe" if params[0] == "logs" => json!("0x2"),
            "eth_subscribe" => json!("0x1"),
            "eth_blockNumber" => json!(format!("{:#x}", self.head)),
            "eth_getBlockByNumber" => block_json(number(&params[0])),
            "eth_getLogs" => json!(lagging_logs(&params[0], self.head)),
            method => panic!("unexpected request {method}"),
        };
        let response = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});

        // The answered head is still the old one, so the client sees the node behind first
        let moves = self.subscribed && method == "eth_blockNumber";
        let pushed = if moves { self.move_on() } else { Vec::new() };
        self.subscribed = !moves && (self.subscribed || params[0] == "logs");

        std::iter::once(response)
            .chain(pushed)
            .map(|message| Message::text(message.to_string()))
            .collect()
    }

    fn move_on(&mut self) -> Vec<Value> {
        match self.role {
            Role::Live => vec![
                notification("0x1", json!(header(LOST))),
                notification("0x2", json!(log_at(LOST, 0))),
            ],
            Role::Stuck => Vec::new(),
            Role::Advancing => {
                let blocks = (self.head + 1).max(LOST)..=AFTER;
                self.head = AFTER;
                blocks
                    .map(|n| notification("0x1", json!(header(n))))
                    .collect()
            }
        }
    }
}

fn number(value: &Value) -> u64 {
    let hex = value.as_str().unwrap().trim_start_matches("0x");
    u64::from_str_radix(hex, 16).unwrap()
}

fn block_json(number: u64) -> Value {
    let mut block = json!(header(number));
    block["transactions"] = json!([]);
    block["uncles"] = json!([]);
    block
}

fn notification(subscription: &str, result: Value) -> Value {
    let params = json!({"subscription": subscription, "result": result});
    json!({"jsonrpc": "2.0", "method": "eth_subscription", "params": params})
}

fn header(number: u64) -> Header {
    let mut header: Header = Header {
        hash: B256::with_last_byte(number as u8),
        ..Default::default()
    };
    header.inner.number = number;
    header.inner.parent_hash = B256::with_last_byte(number as u8 - 1);
    header
}

/// Two logs in `LOST`, one in `AFTER`, as far as the node's `head` reaches.
fn lagging_logs(filter: &Value, head: u64) -> Vec<Log> {
    let range = number(&filter["fromBlock"])..=number(&filter["toBlock"]).min(head);

    [(LOST, 0), (LOST, 1), (AFTER, 0)]
        .into_iter()
        .filter(|(block, _)| range.contains(block))
        .map(|(block, index)| log_at(block, index))
        .collect()
}

fn log_at(block: u64, index: u64) -> Log {
    Log {
        log_index: Some(index),
        ..log(block)
    }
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
