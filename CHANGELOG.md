# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.10] - 2026-12-27

### Added

- `MempoolCollector::subscription` selects a `MempoolSubscription`. `Alchemy(AlchemyPending)` uses
  `alchemy_pendingTransactions`, filtered by `from_addresses` or `to_addresses`, with full bodies or
  `hashes_only`. The lists can change at runtime without a gap; a node that rejects the subscription
  is served by the standard one.
- `MempoolCollector::silence_timeout` ends a stream that stays connected but sends nothing, so the
  engine reconnects. Off by default, 5 minutes on the Alchemy subscription.
- Example `mempool_compare`, which measures the filtered against the plain mempool subscription.

## [0.1.9] - 2026-12-26

### Added

- `BlockCollector::block_time` enables a silence check for a node that stays connected but sends no
  new heads. After `block_time + 3 s` without one the latest block is requested; the stream ends,
  and the engine reconnects and backfills, if the request takes over 3 s or the node is ahead and no
  head arrives within another 3 s. Off by default.
- `Backoff::start`, `BackoffState` and `eth::NoReconnect` are public, for reconnect loops outside
  the engine.

## [0.1.8] - 2026-12-26

### Security

- `TelegramNotifier` errors no longer contain the request URL, which includes the bot token.
- `BundleExecutor` shows only scheme, host and port of a builder URL in errors, logs and `Debug`,
  so keys in the path, query or credentials stay out of them. A URL without a host shows as
  `<invalid url>`.
- The same holds for URLs elsewhere in `eth`: `Debug` of `ProviderSource` and
  `HyperSyncBackfill`, RPC errors in logs, returned errors and `TxFeedback::Failed` (alloy 1.x
  errors named the full URL), and HyperSync errors, which are now plain text. `InvalidUrl` says
  why the URL is invalid instead of repeating it.

## [0.1.7] - 2026-12-25

### Fixed

- A `LogCollector` that reconnects (or lags) while the node is still behind the block to backfill
  from no longer drops the gap: once the node reaches that block it backfills and reports
  `GapFilled`. A `start_block` ahead of the node now does the same, also on the first connect.

## [0.1.6] - 2026-12-25

### Security

- `serde_json` is required in at least 1.0.157 (`bundles`, `telegram`, `test-util`), which fixes
  RUSTSEC-2026-0649, -0650 and -0659.

### Fixed

- `ProviderSource::ws` no longer lets alloy reconnect once on its own. alloy tried one reconnect
  even with `max_retries` 0 and, when it succeeded, resubscribed silently: the stream never ended
  and the logs of the outage were never fetched. Now every break ends the stream, and the engine
  reconnects from the cursor.
- A `LogCollector` without a start block no longer loses the logs of an outage that happens before
  its first log: a reconnect without cursor backfills from the head of the first connect.

## [0.1.5] - 2026-11-29

### Added

- `HyperSyncBackfill::block_fields` selects the block columns HyperSync returns next to the logs
  (default `Number` and `Timestamp`; an empty selection leaves `Log::block_timestamp` unset and
  shrinks every page). Re-exports `HyperSyncBlockField`, `HyperSyncRequestStats` and
  `HyperSyncStreamSummary` for `HyperSyncStreamObserver` implementations.

### Changed

- `#[non_exhaustive]`: add non exhaustive attributes to structs and enums which might get new fields 
  in the future

## [0.1.4] - 2026-11-22

### Changed

- `RpcBackfill` separates failures by cause. A rate-limited `eth_getLogs` (HTTP 429/503, JSON-RPC
  code 429 or a rate-limit message) is retried with the same range after an exponential backoff
  (1 s doubling up to 30 s, 8 times) instead of halving the range. Every other failure still halves
  it. After four pages in a row succeed at a reduced range, the range doubles again, up to `max_range`.

## [0.1.3] - 2026-11-21

### Added

- `ReplayCollector::from_stream` and `ReplayCollector::stream_jsonl` stream recorded events lazily
  in O(1) memory instead of loading the entire tape into RAM, preserving cursor resume.
- `Pace::Capped { max_gap }` replays with original inter-event spacing while clamping large idle
  gaps (e.g. multi-hour/multi-day gaps) to `max_gap`.
- `HyperSyncBackfill::sequential` (`concurrency = 1` for rate-limited tiers),
  `HyperSyncBackfill::log_fields` / `minimal_log_fields` for selecting HyperSync log columns, and
  `HyperSyncBackfill::observer` for forwarding `hypersync_client::StreamObserver` metrics (re-exported
  as `HyperSyncStreamConfig`, `HyperSyncLogField`, `HyperSyncStreamObserver`, `HyperSyncStreamMetrics`).

## [0.1.2] - 2026-11-20

### Added

- `LogBackfill::pages` delivers a gap as a stream of pages; the default wraps `backfill` in one page.
  `RpcBackfill` yields one `eth_getLogs` range per page, `HyperSyncBackfill` one HyperSync response.
- `HyperSyncBackfill::stream_config` sets concurrency and look-ahead of the HyperSync stream.

### Changed

- `LogCollector` delivers a backfill page by page with backpressure instead of loading the whole gap
  into memory first, and backfills again up to the new head before it reports `GapFilled`.
- `HyperSyncBackfill` fetches pages ahead in parallel through `hypersync_client::Client::stream`,
  falls back to `eth_getLogs` only above HyperSync's archive height, and fills `block_timestamp`.

### Fixed

- `LogCollector` lost logs when the strategy applied backpressure for longer than the node's
  subscription buffer (16 entries by default) lasted, for example during a large backfill: alloy
  dropped the oldest entries silently. A lagging subscription now triggers a backfill from the last
  delivered block.

## [0.1.1] - 2026-11-19

### Fixed

- After a strategy restart, `Dropped` and `Lagging` notices and `Latest` values left over from the
  interrupted drain are delivered right away instead of waiting for the next drop or update.

## [0.1.0] - 2026-11-18

### Added

- Engine with collectors, strategies and executors, each in its own task.
- Delivery per subscription: `Lossless`, `DropNewest`, `DropOldest`, `Latest`, with `Dropped` and
  `Lagging` system events and `OnFull::Abort`.
- Reconnect with exponential backoff and cursor resume; `GapFilled` / `GapUnfilled`.
- Strategy failure policy: `OnError`, `OnPanic::Abort`, `OnPanic::Restart` via factory.
- Opportunity tasks with a per-strategy limit and cancellation on shutdown.
- Action routing by `Executor::handles`, per-executor queues, concurrency and timeouts.
- Orderly shutdown with a single deadline; SIGINT/SIGTERM handling (`signal`).
- Built-in `IntervalCollector`, `ChannelCollector`, `MapCollector`, `PrintExecutor`, `NoopExecutor`.
- Non-blocking notifications: `LogNotifier`, `QueuedNotifier`, `TelegramNotifier` (`telegram`).
- Metrics through the `metrics` facade (`metrics`); `/healthz` and `/metrics` (`http`).
- Test utilities: `ReplayCollector`, `RecordingCollector`, `CapturingExecutor`, `Harness` (`test-util`).
- EVM module on alloy 1.x (`evm-alloy1`) or 2.x (`evm-alloy2`): `BlockCollector`, `LogCollector`,
  `LogsInBlockCollector`, `FullBlockCollector`, `PollFullBlockCollector`, `MempoolCollector`
  (`mempool`), `HyperSyncBackfill` (`hypersync`), `TransactionExecutor`, `RawTransactionExecutor`,
  `BundleExecutor` (`bundles`).
