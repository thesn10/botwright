//! The mempool collector on Alchemy's subscription against a local node that the test scripts.

#![cfg(all(
    feature = "mempool",
    any(feature = "evm-alloy1", feature = "evm-alloy2")
))]

use std::time::Duration;

use botwright::eth::alloy::primitives::{Address, B256};
use botwright::eth::{
    AlchemyPending, MempoolCollector, MempoolSubscription, PendingTransaction, Transaction,
};
use botwright::{Collector, Item};
use futures::{SinkExt, StreamExt, TryStreamExt, future, stream};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const TIMEOUT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(300);

#[tokio::test]
async fn switches_subscriptions_without_gap_or_duplicate() {
    let (mut node, url) = Node::start().await;
    let (list, addresses) = watch::channel(Vec::new());
    let mut seen = run(alchemy(url, AlchemyPending::new().to_addresses(addresses)));

    let hashes = node.expect("eth_subscribe").await;
    assert_eq!(hashes["params"], json!(["newPendingTransactions"]));
    node.reply(&hashes, json!("0xa"));
    node.push("0xa", json!(hash(1)));
    node.load(1).await;
    assert_eq!(delivered(&mut seen, 1).await, [hash(1)]);

    // A hash announced while the filtered subscription is still opening
    list.send(vec![address(1)]).unwrap();
    let filtered = node.expect("eth_subscribe").await;
    assert_eq!(filtered["params"], to_filter(&[address(1)]));
    node.push("0xa", json!(hash(2)));
    node.reply(&filtered, json!("0xb"));
    assert_eq!(
        node.expect("eth_unsubscribe").await["params"],
        json!(["0xa"])
    );
    node.load(2).await;
    node.push("0xb", transaction(2));
    node.push("0xb", transaction(3));
    assert_eq!(delivered(&mut seen, 2).await, [hash(2), hash(3)]);

    // A transaction announced by both the old and the new filtered subscription
    list.send(vec![address(2), address(1)]).unwrap();
    let wider = node.expect("eth_subscribe").await;
    assert_eq!(wider["params"], to_filter(&[address(1), address(2)]));
    node.push("0xb", transaction(4));
    node.reply(&wider, json!("0xc"));
    assert_eq!(
        node.expect("eth_unsubscribe").await["params"],
        json!(["0xb"])
    );
    node.push("0xc", transaction(4));
    node.push("0xc", transaction(5));
    assert_eq!(delivered(&mut seen, 2).await, [hash(4), hash(5)]);
    assert!(timeout(QUIET, seen.recv()).await.is_err());

    // An empty list goes back to the hashes
    list.send(Vec::new()).unwrap();
    let back = node.expect("eth_subscribe").await;
    assert_eq!(back["params"], json!(["newPendingTransactions"]));
    node.reply(&back, json!("0xd"));
    assert_eq!(
        node.expect("eth_unsubscribe").await["params"],
        json!(["0xc"])
    );
}

#[tokio::test]
async fn splits_the_list_and_keeps_unchanged_parts_open() {
    let (mut node, url) = Node::start().await;
    let all: Vec<Address> = (1..=2500).map(address).collect();
    let (list, addresses) = watch::channel(all.clone());
    let mut seen = run(alchemy(url, AlchemyPending::new().to_addresses(addresses)));

    let ids = ["0x1", "0x2", "0x3"];
    let opened: Vec<Value> = stream::iter(ids)
        .fold(
            (&mut node, Vec::new()),
            |(node, mut params), id| async move {
                let request = node.expect("eth_subscribe").await;
                node.reply(&request, json!(id));
                params.push(request["params"].clone());
                (node, params)
            },
        )
        .await
        .1;
    let chunks: Vec<Value> = all.chunks(1000).map(to_filter).collect();
    assert_eq!(opened, chunks);

    ids.iter()
        .zip(1..)
        .for_each(|(id, n)| node.push(id, transaction(n)));
    assert_eq!(delivered(&mut seen, 3).await, [hash(1), hash(2), hash(3)]);

    let grown: Vec<Address> = (1..=2501).map(address).collect();
    list.send(grown.clone()).unwrap();
    let last = node.expect("eth_subscribe").await;
    assert_eq!(last["params"], to_filter(&grown[2000..]));
    node.reply(&last, json!("0x4"));
    assert_eq!(
        node.expect("eth_unsubscribe").await["params"],
        json!(["0x3"])
    );
}

#[tokio::test]
async fn rejected_filter_falls_back_to_hashes() {
    let (mut node, url) = Node::start().await;
    let (_list, addresses) = watch::channel(vec![address(1)]);
    let mut seen = run(alchemy(url, AlchemyPending::new().to_addresses(addresses)));

    let filtered = node.expect("eth_subscribe").await;
    node.reject(&filtered);
    let hashes = node.expect("eth_subscribe").await;
    assert_eq!(hashes["params"], json!(["newPendingTransactions"]));
    node.reply(&hashes, json!("0xa"));
    node.push("0xa", json!(hash(1)));
    node.load(1).await;
    assert_eq!(delivered(&mut seen, 1).await, [hash(1)]);
}

#[tokio::test]
async fn silent_subscription_ends_the_stream_with_an_error() {
    let (mut node, url) = Node::start().await;
    let collector = MempoolCollector::ws("mempool", url).silence_timeout(QUIET);
    let mut seen = run(collector);

    let hashes = node.expect("eth_subscribe").await;
    node.reply(&hashes, json!("0xa"));
    let end = timeout(TIMEOUT, seen.recv()).await.unwrap().unwrap();
    assert!(end.unwrap_err().contains("silent"));
    assert!(seen.recv().await.is_none());
}

#[tokio::test]
async fn filtered_stream_ends_when_the_connection_breaks() {
    let (mut node, url) = Node::start().await;
    let (_list, addresses) = watch::channel(vec![address(1)]);
    let mut seen = run(alchemy(url, AlchemyPending::new().to_addresses(addresses)));

    let filtered = node.expect("eth_subscribe").await;
    node.reply(&filtered, json!("0xa"));
    drop(node);
    assert!(timeout(TIMEOUT, seen.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn both_lists_share_the_limit_of_one_subscription() {
    let (mut node, url) = Node::start().await;
    let from: Vec<Address> = (1..=600).map(address).collect();
    let (list, to) = watch::channel(Vec::new());
    let options = AlchemyPending::new()
        .from_addresses(from.clone())
        .to_addresses(to);
    let mut seen = run(alchemy(url, options));

    // The empty `to` list is left out of the filter
    let first = node.expect("eth_subscribe").await;
    assert_eq!(first["params"], filter(json!({"fromAddress": from})));
    node.reply(&first, json!("0x1"));

    let to: Vec<Address> = (1001..=1600).map(address).collect();
    list.send(to.clone()).unwrap();
    let senders = node.expect("eth_subscribe").await;
    let params = json!({"fromAddress": from, "toAddress": to[..400]});
    assert_eq!(senders["params"], filter(params));
    node.reply(&senders, json!("0x2"));
    let rest = node.expect("eth_subscribe").await;
    assert_eq!(rest["params"], to_filter(&to[400..]));
    node.reply(&rest, json!("0x3"));
    assert_eq!(
        node.expect("eth_unsubscribe").await["params"],
        json!(["0x1"])
    );

    // One transaction matching both parts
    node.push("0x2", transaction(1));
    node.push("0x3", transaction(1));
    node.push("0x3", transaction(2));
    assert_eq!(delivered(&mut seen, 2).await, [hash(1), hash(2)]);
    assert!(timeout(QUIET, seen.recv()).await.is_err());
}

#[tokio::test]
async fn hashes_only_loads_every_transaction_once() {
    let (mut node, url) = Node::start().await;
    let options = AlchemyPending::new()
        .from_addresses(vec![address(1)])
        .hashes_only(true);
    let mut seen = run(alchemy(url, options));

    let subscribed = node.expect("eth_subscribe").await;
    let params = json!({"fromAddress": [address(1)], "hashesOnly": true});
    assert_eq!(
        subscribed["params"],
        json!(["alchemy_pendingTransactions", params])
    );
    node.reply(&subscribed, json!("0x1"));
    node.push("0x1", json!(hash(1)));
    node.load(1).await;
    node.push("0x1", json!(hash(1)));
    node.push("0x1", json!(hash(2)));
    node.load(2).await;
    assert_eq!(delivered(&mut seen, 2).await, [hash(1), hash(2)]);
}

#[tokio::test]
async fn without_lists_everything_is_subscribed() {
    let (mut node, url) = Node::start().await;
    let mut seen = run(alchemy(url, AlchemyPending::new()));

    let subscribed = node.expect("eth_subscribe").await;
    assert_eq!(subscribed["params"], filter(json!({})));
    node.reply(&subscribed, json!("0x1"));
    node.push("0x1", transaction(1));
    assert_eq!(delivered(&mut seen, 1).await, [hash(1)]);
}

type Delivered = mpsc::UnboundedReceiver<Result<B256, String>>;

/// Drives the collector in the background and forwards hashes and errors.
fn run(collector: MempoolCollector) -> Delivered {
    let (sender, receiver) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let items = Collector::<PendingTransaction<Transaction>>::connect(&collector, None)
            .await
            .unwrap();
        items
            .into_stream()
            .map(|item| match item {
                Ok(Item::Event { event, .. }) => Ok(event.hash),
                Ok(other) => panic!("unexpected {other:?}"),
                Err(err) => Err(err.to_string()),
            })
            .map(Ok)
            .forward(futures::sink::unfold(sender, |sender, item| async move {
                sender.send(item).map(|()| sender)
            }))
            .await
            .unwrap_or_default();
    });
    receiver
}

/// The next `count` delivered hashes, sorted.
async fn delivered(seen: &mut Delivered, count: usize) -> Vec<B256> {
    let mut hashes: Vec<B256> = stream::poll_fn(|cx| seen.poll_recv(cx))
        .take(count)
        .map(Result::unwrap)
        .take_until(tokio::time::sleep(TIMEOUT))
        .collect()
        .await;
    hashes.sort();
    hashes
}

/// The server side of one connection; requests arrive here, answers are sent by hand.
struct Node {
    requests: mpsc::UnboundedReceiver<Value>,
    answers: mpsc::UnboundedSender<Value>,
}

impl Node {
    async fn start() -> (Self, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (request, requests) = mpsc::unbounded_channel();
        let (answers, mut outgoing) = mpsc::unbounded_channel::<Value>();

        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut sink, source) = accept_async(socket).await.unwrap().split();
            let reading = source
                .try_filter_map(|message| async move { Ok(message.into_text().ok()) })
                .try_filter(|text| future::ready(!text.is_empty()))
                .try_for_each(|text| {
                    let _ = request.send(serde_json::from_str(&text).unwrap());
                    future::ready(Ok(()))
                });
            let writing = stream::poll_fn(|cx| outgoing.poll_recv(cx))
                .map(|value: Value| Ok(Message::text(value.to_string())))
                .forward(&mut sink);
            // Ends, and drops the socket, when the test drops the node
            tokio::select! {
                _ = reading => {}
                _ = writing => {}
            }
            let _ = sink.close().await;
        });

        (Self { requests, answers }, url)
    }

    async fn expect(&mut self, method: &str) -> Value {
        let request = timeout(TIMEOUT, self.requests.recv()).await;
        let request = request.expect("request in time").expect("connected");
        assert_eq!(request["method"], method, "{request}");
        request
    }

    async fn load(&mut self, n: u64) {
        let request = self.expect("eth_getTransactionByHash").await;
        assert_eq!(request["params"], json!([hash(n)]));
        self.reply(&request, transaction(n));
    }

    fn send(&self, message: Value) {
        self.answers.send(message).unwrap();
    }

    fn reply(&self, request: &Value, result: Value) {
        self.send(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}));
    }

    fn reject(&self, request: &Value) {
        let error = json!({"code": -32602, "message": "unknown subscription"});
        self.send(json!({"jsonrpc": "2.0", "id": request["id"], "error": error}));
    }

    fn push(&self, subscription: &str, result: Value) {
        let params = json!({"subscription": subscription, "result": result});
        self.send(json!({"jsonrpc": "2.0", "method": "eth_subscription", "params": params}));
    }
}

fn hash(n: u64) -> B256 {
    B256::left_padding_from(&n.to_be_bytes())
}

fn address(n: u64) -> Address {
    Address::left_padding_from(&n.to_be_bytes())
}

fn alchemy(url: String, options: AlchemyPending) -> MempoolCollector {
    MempoolCollector::ws("mempool", url).subscription(MempoolSubscription::Alchemy(options))
}

/// The params of a subscription with full bodies.
fn filter(mut lists: Value) -> Value {
    lists["hashesOnly"] = json!(false);
    json!(["alchemy_pendingTransactions", lists])
}

fn to_filter(to: &[Address]) -> Value {
    filter(json!({"toAddress": to}))
}

fn transaction(n: u64) -> Value {
    json!({
        "hash": hash(n), "nonce": "0x0", "blockHash": null, "blockNumber": null,
        "transactionIndex": null, "from": address(1), "to": address(2), "value": "0x0",
        "gas": "0x5208", "gasPrice": "0x1", "input": "0x", "type": "0x0", "chainId": "0x1",
        "v": "0x25", "r": "0x1", "s": "0x1",
    })
}
