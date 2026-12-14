# Changelog

All notable public QTStreamX changes are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.8.0] — 2026-12-14

First release without a release-candidate suffix. The version moves from 0.1 to 0.8 to reflect how far the
library has come; the API can still change before 1.0.

### Changed

- Runtime dependencies of the NATS transport: `jnats` 2.26.2 (was 2.20.6) and `bcprov-lts8on` 2.73.12.1 (was 2.73.11).
- Build and test tooling updated (JUnit 6.1.3, Mockito 5.23.0, Gradle and GitHub actions).

### Fixed

- Bybit spot: a subscribe frame refused with `Invalid symbol :[topic]` is now re-sent without that topic; before,
  its other topics got no data until the next reconnection.
- Bybit: a refused topic is asked again, alone, with growing delays (5 s up to 5 min, eight times), so a pair
  announced a moment before the socket knows it is still captured. Each connection starts its own count.

### Added

- `LinkManager.addInstrument(Instrument)`: subscribes an instrument at once, without waiting for the next discovery
  refresh, on a link with room or on a new one. Discovery keeps the last word after one refresh interval.

## [0.1.0-rc.9] — 2026-12-03

### Fixed

- `LinkManager.start` repeats a first discovery that fails or lists nothing, with backoff, until one yields
  instruments. A failure used to be logged and never retried, since only a successful discovery scheduled the
  periodic refresh: that exchange market stayed uncaptured until a restart. The returned stage still
  completes after the first attempt.
- `LinkManager` closes and forgets a link that a refresh leaves without instruments. Such a link stayed in
  the pool and, at its next renewal or disconnection, tried to connect with nothing subscribed, failed and
  retried for as long as the process lived: no data was lost, but the link counted as down.
- `LinkManager` ignores a refresh that returns no instruments while it holds some, for every exchange,
  instead of removing them all.
- `BybitInstrumentsCache.refresh` fails when a page answers with a non-zero `retCode` or without an
  instrument list. It used to complete with whatever it had, none or only the earlier pages, and the manager
  removed every instrument missing from it.

## [0.1.0-rc.8] — 2026-11-28

### Changed

- `BybitStreamClient` emits at most one funding record per instrument per exchange second. Bybit pushes a
  linear `tickers` delta up to every 100 ms and every delta used to become a funding record carrying the last
  known rate, so a minute at the US open held 207 421 records for 907 instruments, 99.45 % of them identical
  to the previous record of the same instrument. The second is taken from the exchange timestamp of the
  message, not from the local clock, so every replica and every node keeps the same record of each second. A
  change of the funding rate or of the next funding time always goes out, even inside a second already
  emitted; the mark price alone does not count. The environment variable
  `QTSTREAMX_BYBIT_FUNDING_MIN_INTERVAL_MS` overrides the interval in milliseconds, and `0` restores one
  record per delta.

## [0.1.0-rc.7] — 2026-11-25

### Fixed

- `BinanceStreamClient` requests a stream registered after the connection is open with a live
  `SUBSCRIBE`. The stream list is read from the connection URL, so such a stream used to take
  effect only at the next reconnection, which for a long-lived link can be a day away. Requests
  are coalesced, sent in frames of at most 50 streams and spaced to stay under the exchange's
  control-message cap; a stream already requested is never sent twice, a refused request is
  logged, and a request that cannot be sent (socket closed) is dropped because the stream is
  already in the registry and joins the next connection's URL.
- `BybitStreamClient` requests a topic registered after the connection is open with a live
  `subscribe` op, with the same coalescing, frames of at most 10 topics and spacing. Before, the
  topic was sent only with the next connection's initial subscribe. Live frames never interleave
  with the initial ones, and the answer to a live request (identified by its `req_id`) is checked:
  a refusal is logged, the topic stays in the registry, and the other topics of that frame are requested again
  without the one Bybit names.

## [0.1.0-rc.6] — 2026-11-25

### Fixed

- `BybitStreamClient` subscribes the USDC-settled linear perpetuals by the symbol Bybit lists for them.
  Bybit names them `<BASE>PERP`, but the topic was built as base plus quote (`tickers.BTCUSDC`), which does not
  exist, and Bybit rejects the WHOLE subscribe frame that carries an unknown topic: the other topics sharing that
  frame never streamed either. The listed symbol is read from the instrument listing (`BybitInstrumentsCache`) and
  only for perpetual contracts, so a dated future never renames its perpetual; an instrument whose symbol is
  base plus quote keeps it, and so does one that has not been listed.
- `BybitStreamClient` answers a rejected subscribe frame: the refusal is logged at WARN with the exchange's
  message, the topics it names are dropped, and the rest of the frame is sent again. Before, the refusal was
  discarded without a trace and the rest of the frame stayed dead until the next reconnection, which sent the same
  frame again.

## [0.1.0-rc.5] — 2026-11-14

### Fixed

- `EvmRpcLogStream` no longer loses the logs of the blocks mined between the end of the history it reads
  over HTTP and the first block its WebSocket delivers. The history stops at the head minus the confirmation
  depth, as read when it began, and a `logs` subscription delivers only what is mined after it is active, so
  those blocks belonged to neither, and on a chain that mines several blocks a second with a history that takes
  minutes they were minutes of logs. After subscribing, the stream now reads over HTTP everything from its
  cursor up to the head, buffers what the subscription delivers meanwhile and deduplicates it against that
  read, and holds back releases until that pass is done, so every log reaches the handler once and in chain
  order. It applies to `start`, `startRecoverable` and a reconnection.

### Added

- `EvmRpcLogStream.awaitSubscriptionAcks(Duration)` makes the stream read the head for that last pass only after
  the provider has acknowledged both subscriptions (logs and new heads), and fail the connection, so that it is
  retried, if it does not do so in time. It is off by default.

### Changed

- The macOS ARM64 native build runs on `macos-15`: GitHub no longer provides the `macos-14`
  runner the workflow used, so the job was cancelled before it started.
- The README has a badge header, an installation section with Maven and Gradle
  snippets, and a quick start.

## [0.1.0-rc.4] — 2026-10-07

### Added

- `EvmRpcHistoricalLogStream` replays confirmed logs over one closed block range
  over JSON-RPC HTTP only: no WebSocket, no checkpoint, and no replay ceiling, because
  an explicitly bounded range is not a backlog. Replaying the same range against
  unchanged chain state emits the same logs in the same order. A range that is not yet
  confirmed is rejected with `EvmHistoricalRangeNotFinalizedException`, and a finished
  replay reports the new `EvmLogStreamStatus.COMPLETED`.
- `CandleInterval.ONE_SECOND`.
- `Link.openClients()` and `LinkManager.openClientCount()` report how many stream
  clients a link has opened and not closed. It is one per connected link; a higher
  number means clients were orphaned with their socket still open.

### Fixed

- A `Link` could leave a stream client open forever, still delivering data to the
  link's sinks, so the exchange saw more connections than links and every message
  arrived more than once. Two reconnects running at the same time (a renewal and a
  dropped socket, for example) each opened a client and the second replaced the
  first without closing it. Reconnects are now one at a time per link, and a client
  is closed on every path that abandons it: a failed connect, a replaced client, or
  a link closed while a reconnect was in flight.
- Every successful reconnect armed another preemptive-renewal timer without
  cancelling the previous one, and each timer re-armed itself, so a link that had
  dropped a few times renewed several times a day and the renewals could overlap.
  A link now holds a single renewal timer.
- `EvmBlockTimestampResolver` compared its epoch-seconds input against block
  timestamps in epoch microseconds, so every lookup resolved to block 0.
- The installed-CLI tests failed on build hosts that export `JAVA_TOOL_OPTIONS`,
  because the JVM's own notice on standard error was counted as output of the
  executable under test. They no longer inherit the JVM option variables.

## [0.1.0-rc.3] — 2026-09-03

### Added

- `uniswap format` converts a completed DEX trade capture into a QTSurfer ticker
  dataset CSV, preserving microsecond timestamps and plain decimal values.

### Changed

- The DEX discovery CLI now validates the provider configuration before an
  on-chain request or capture starts, and identifies the option or environment
  variable that supplied it without exposing an endpoint value. It deliberately
  keeps RPC endpoints runtime-only rather than shipping a default provider.

## [0.1.0-rc.2] — 2026-08-31

### Changed

- Bumped `org.awaitility:awaitility` to 4.3.0, `com.alibaba.fastjson2:fastjson2`
  to 2.0.64, `org.slf4j:slf4j-api`/`slf4j-simple` to 2.0.18,
  `org.graalvm.buildtools.native` to 1.1.10, and the Gradle wrapper to 9.7.1.
- Bumped the pinned GitHub Actions versions used in CI (`checkout`,
  `setup-java`, `setup-gradle`, `wrapper-validation`, `setup-graalvm`).

### Fixed

- `FileEvmLogCheckpointStore.save()` could mask the real exception with a
  cleanup failure from its `finally` block if the atomic rename itself failed.

## [0.1.0-rc.1] — 2026-08-23

### Added

- First public release candidate of the modular Java 25 market-data streaming
  libraries and DEX discovery CLI.
- JitPack publication for the approved library modules.
- JVM and native (Linux AMD64, macOS ARM64, Windows AMD64) CLI distribution
  metadata.
