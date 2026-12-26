# tickstream-cpp

[English](README.md) | [简体中文](README.zh-CN.md)

![C++20](https://img.shields.io/badge/C%2B%2B-20-00599C?logo=cplusplus&logoColor=white) ![License: MIT](https://img.shields.io/badge/License-MIT-2E7D32) [![CI](https://github.com/SwainGao/tickstream-cpp/actions/workflows/ci.yml/badge.svg)](https://github.com/SwainGao/tickstream-cpp/actions/workflows/ci.yml)

**Disclaimer:** `tickstream-cpp` is an independent, unofficial open-source project.
It is not affiliated with, endorsed by, or sponsored by Tickstream. “Tickstream”
is a trademark of its respective owner.

**Commercial and compliance risks:** Using this client and the Tickstream
service involves commercial, operational and regulatory risks. Before use,
independently assess the applicable [Tickstream terms](https://tick-stream.xyz/terms),
exchange and data-vendor rules, subscription classification, permitted use and
redistribution restrictions. Use your own valid credentials and subscription.
Service interruptions, delayed or incorrect data, and software defects can
cause financial loss. Each user is responsible for evaluating these risks and
determining whether the service and client are suitable for their intended use.

C++20 low-latency client for Tickstream market data (CME futures and options).

[中文开发报告](docs/REVIEW.zh-CN.md) · [L1 修复与验收](docs/l1/README.md) · [混合行情](docs/l1/HYBRID.zh-CN.md) · [Performance and reproduction](docs/PERFORMANCE.md)

## At a glance

| Component | Purpose | Important boundary |
| --- | --- | --- |
| `StreamClient` | WebSocket events and reconnect lifecycle | Resubscription does not recover missing trades |
| `RestClient` | Quotes, symbols and historical queries | A quote is a snapshot; access depends on entitlement |
| `HybridClient` | Combine streaming trades with sampled quotes | `ready()` requires fresh data and no known gap |
| `TickQueue` / `SpscRing` | Bounded single-producer / single-consumer handoff | A full queue is a gap, not permission to overwrite |
| Backfill | Explicit recovery of a closed-off interval | Caller supplies the committed prefix and handles errors |

```mermaid
flowchart LR
    TS[Tickstream API] -->|WebSocket events| WS[StreamClient]
    TS -->|REST snapshots and history| REST[RestClient]
    WS --> PARSE[Frame parser]
    PARSE --> CALLBACK[Event handlers]
    CALLBACK -->|optional| Q[TickQueue / SPSC]
    Q --> STRATEGY[Consumer]
    PARSE --> HYBRID[HybridClient]
    REST --> HYBRID
    HYBRID -->|freshness and gap checks| STATE[MarketState]
    REST --> BACKFILL[Explicit backfill]
```

The queue path is optional; `HybridClient` combines the stream and a separate
serial quote worker. A sampled spread is not a trade-time order book. See the
[SI validation report](docs/l1/HYBRID.zh-CN.md) for measured scope and the
[performance notes](docs/PERFORMANCE.md) for benchmark conditions.

### Start here

1. [Build and test](#build), then [install the package](#consuming-the-installed-package).
2. For trade and quote semantics, read [Futures L1](#futures-l1-snapshots-ticks-and-gaps).
3. Choose [direct callbacks or an SPSC handoff](#choosing-a-tick-delivery-path); consult the [hybrid example](#hybrid-l1-streaming-trades-with-a-sampled-spread) if both feeds are needed.
4. Run live examples only with your own authorized credentials and an agreed request budget; offline tests do not require an API key.

## Highlights

- **Public value types** for every streaming frame (`types.hpp`), including
  `BookSide::Unknown` / `L3Action::Unknown`, local monotonic `recv_ts_ns`,
  `BookFrame::tsu`, `FlashEvent::price`/`size`, `Welcome::capabilities`, and
  `StreamError::symbol`/`requires_plan`.
- **Reusable frame parser** (`src/frame_parser.{hpp,cpp}`): direct key matching
  for compact `tick`, `bbo` and `l3`; SSE2 digit masks for common `book` levels
  with a portable scalar path. Prices use exact decimal scaling under the default
  IEEE-754 rounding mode. Integer fields avoid a round trip through `double`.
  Storage is reused after warm-up; other layouts use simdjson On-Demand.
- **WebSocket streaming client** (`StreamClient`) on Boost.Beast:
  - Single I/O thread with optional Linux thread name, CPU pinning and local busy polling
  - `shared_ptr<Connection>` keeps transport storage alive for async operations
  - TLS CA + hostname verification (`host_name_verification`), RFC 6066 IP SNI
    guard, and TLS 1.3 session resumption cache across reconnects
  - `TCP_NODELAY`, configurable `SO_RCVBUF`, `connect_timeout` covering DNS+TLS+WS,
    exact liveness deadline, server ping `id` echo, real WebSocket close code/reason
    propagation, and zero-copy padded `flat_buffer` parsing
  - Thread-safe, ref-counted, deduplicated subscriptions; idempotent disconnect
    state machine; lock-free single-writer `AtomicStreamStats`; `stop()`-from-callback
    safety; safe `start()` after `stop()`; movable PIMPL handle
- **REST client** (`RestClient`) on libcurl:
  - Typed market-data endpoints (`symbols`, `public/metrics`, `quote`, `ticks`,
    `l3`, `history/ticks`, `history/book`, `options`, `options/chain`, 14 `OptionRequest`
    row types, `expirations`, `strikes`) plus generic `get_raw`/`post_raw`
  - Checked one-time initialization, up to 16 idle `CURL*` handles per
    transport, exception-safe callbacks, response size cap, `100 Continue` header
    reset, `CURLOPT_ERRORBUFFER`, `CONNECTTIMEOUT_MS`, `TCP_NODELAY`, protocol
    restriction, and custom CA bundle support
  - Strict non-2xx error handling, root JSON validation, `ErrorCategory::Config`
    validation (missing/CRLF API key, invalid `OptionRequest`), `Error::is_gated()`,
    64-bit integer preservation in `RowField`, exponential backoff retries with
    capped `Retry-After` sleep on idempotent `GET` only. The default transport
    starts `POST` on a fresh connection; the SDK does not retry it.
- **`SpscRing<T>`**: bounded lock-free single-producer/single-consumer ring with
  cache-line-separated producer/consumer indices, cached peer indices, `memcpy`
  raw aligned storage, batch push/pop, and overflow/underflow guards.

For a live option chain use `client.get_live_option_chain("QQQ")` (the Python
and Rust SDKs’ `/options?underlying=QQQ`). Existing `get_option_chain("QQQ")`
calls continue to request `/options/chain?symbol=QQQ`.

## Build

```sh
cmake -S . -B build -G Ninja          # FetchContent pulls simdjson/googletest/benchmark
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Presets are also provided in `CMakePresets.json` (`release`, `asan`, `tsan`):

```sh
cmake --preset release && cmake --build --preset release
```

`tools/verify.sh release|san|tsan|hybrid|bench` runs the Release tests, ASan+UBSan
(with `-fno-sanitize-recover=all` and `halt_on_error=1`), TSan, hybrid validation, or benchmarks.
All automated tests are offline (fixture replay, loopback WebSocket, and
POSIX loopback HTTP).

Requirements: C++20 compiler, CMake >= 3.24, Threads, Boost >= 1.81 (headers),
OpenSSL, and libcurl.

Component switches: `-DTS_USE_SYSTEM_DEPS=ON`, `-DTS_BUILD_STREAM=OFF`,
`-DTS_BUILD_REST=OFF`, `-DTS_BUILD_TESTS=OFF`, `-DTS_BUILD_BENCHMARKS=OFF`,
`-DTS_BUILD_EXAMPLES=OFF`.

## Consuming the installed package

```sh
cmake --install build --prefix /path/to/prefix
# consumer CMakeLists.txt:
find_package(tickstream 0.1 CONFIG REQUIRED)
target_link_libraries(app PRIVATE tickstream::tickstream)
```

In FetchContent mode, amalgamated `simdjson.cpp` is compiled into
`libtickstream.a` (so consumers linking their own `simdjson` version should use
`-DTS_USE_SYSTEM_DEPS=ON` to avoid duplicate symbols). `find_package(tickstream)`
may safely be called multiple times in the same configure tree.

## Futures L1: snapshots, ticks and gaps

Use a [root symbol](https://tick-stream.xyz/docs/symbols) such as `SI`, not the
current expiry shown in `get_symbols()`. The series rolls automatically.
`get_quote()` returns a snapshot, not a stream of bid/ask sizes. For stricter
checks, set `RestConfig::strict_l1_parsing = true` before constructing the
client. This checks required quote fields and tick page counts, types and
echoed symbols. It does not prove that a page is complete or a quote is fresh.
Rebuild consumers with the matching library: `RestConfig` and `Quote` grew.

When a connection drops or `on_warning` reports `ticks_lagged`, mark a gap.
Resubscription does not replay trades. On a separate worker, call
`tickstream::backfill_ticks(config, gap, committed)` from
[`tick_backfill.hpp`](include/tickstream/tick_backfill.hpp). Use a closed-off
recent interval `TickGap{"SI", start_sec, end_sec, max_pages}` in UTC, end
exclusive. Supply the complete ordered prefix already processed in the first
second, or replace the whole interval rather than appending. Only commit on
success. This is explicit REST work, with one request per page and no retries.

Manual examples use `TICKSTREAM_API_KEY` from the environment. `ts_smoke SI`
checks an L1 quote and ticks; `--book` adds L2. `ts_two_conn_smoke` uses two
connections. Exit codes: 0 data received, 1 failure or unconfirmed, 2 usage or
missing key, 3 confirmed but missing data. These examples are separate from
the [bounded SI comparison](docs/l1/README.md).

### Avoid repeated REST handshakes

Keep one `RestClient` alive when possible. It already reuses connections.
If short-lived jobs or hybrid sessions must construct their own clients,
keep the **pool** alive instead:

```cpp
#include <memory>
#include <tickstream/rest_client.hpp>

auto make_quote_reader() {
  tickstream::RestConfig cfg;  // default: key from TICKSTREAM_API_KEY
  cfg.connection_pool = std::make_shared<tickstream::RestConnectionPool>();
  return [cfg] { return tickstream::RestClient(cfg).get_quote("SI"); };
}
```

Keep the reader returned by `make_quote_reader()` across jobs. Each call to
the reader still requests a new snapshot. For hybrid sessions, set
`config.rest = cfg` before constructing each `HybridClient`. No WebSocket
subscription, gap state or quote is shared. A closed connection is not
guaranteed reusable. No background requests are made by the pool.

The first default client binds the pool to its resolved key, base URL, CA
path, timeouts, response size limit, `tcp_keepalive`, `max_idle_age` and `protocol`.
Other combinations use private transports. Custom transports are unaffected. Retire the pool
and its clients on key or trust-store rotation. Rebuild clients against
the new headers (`RestConfig`, `StreamHandlers` and `HybridConfig` changed size).
Run `tools/verify.sh reuse` on Linux for the offline comparison, or see
the [latency report](docs/l1/LATENCY.zh-CN.md).

Leave `RestConfig::protocol` at `RestProtocol::Automatic` for normal use.
For controlled tests, `Http11` requests HTTP/1.1, `Http2Tls` prefers HTTP/2
over TLS with fallback, and `Http3Only` requires HTTPS and an HTTP/3-enabled
libcurl 7.88+ (no fallback). Inspect `RestTransfer::http_version` for the
actual response: 10, 11, 20, 30 or 0 when unknown. A new QUIC connection
does not have separate TCP/TLS phases; both are reported as -1.

### Warm the first quote with an existing contract lookup

If startup already needs the futures mapping, call `feed.prepare()` **once**
on the owner thread before `feed.start()`. It replaces a separate
`get_symbols()`; don't do both. The synchronous lookup costs one authenticated
GET with no SDK retry, outside `max_quotes`. Skip it for a one-off quote.
Use the same `RestClient` for both calls in a REST-only application.

```cpp
// Inside the session owner, with <tickstream/hybrid_client.hpp> included.
tickstream::HybridConfig config;
config.symbol = "SI";
config.stream.path = "/v1";
config.rest.tcp_keepalive = true;  // OS probes, not an HTTP polling loop
config.rest.max_idle_age = std::chrono::seconds{60};  // optional reuse limit
std::size_t completed = 0, reused = 0, resumed = 0;
config.rest.on_transfer = [&](const tickstream::RestTransfer& t) {
  if (t.transport_ok && t.new_connections >= 0) {
    ++completed;
    if (t.new_connections == 0) ++reused;
  }
};
config.on_connect_timing = [&](const tickstream::ConnectTiming& t) {
  if (t.tls_session_reused) ++resumed;
};
tickstream::HybridClient feed(config);
auto mapping = feed.prepare();
if (!mapping || mapping->exchange != "COMEX") return 1;
if (!feed.start()) return 1;
// Run the application loop. Stop and join the feed when finished.
feed.stop();  // Read these single-session counters only after joining.
```

The returned mapping identifies the contract at lookup time; the subscription
still uses the root. A failed lookup blocks this session. The quote worker
reuses the prepared client but waits for WS confirmation. Keep both callbacks
short: REST telemetry runs on the calling thread, WS timing on the I/O thread.
For standalone WS, set `StreamHandlers::on_connect_timing`. See
[connection timing and validation](docs/l1/WARMUP.zh-CN.md).

### Hybrid L1: streaming trades with a sampled spread

Build with both REST and streaming enabled. Use one
[`HybridClient`](include/tickstream/hybrid_client.hpp) per root, with a key
in `TICKSTREAM_API_KEY`. In the application that owns the session:

```cpp
#include <tickstream/hybrid_client.hpp>

tickstream::HybridConfig config;
config.symbol = "SI";
config.rest.timeout = std::chrono::seconds(5);
tickstream::HybridClient feed(config);
if (!feed.start()) return 1;

// On each consumer iteration, read a new snapshot:
const auto state = feed.snapshot();
if (state.ready()) {
  // state.trade.price is from WS; state.quote.mid and spread are sampled.
  // state.volume.buy and sell count contracts received in the last second.
}
// On shutdown:
feed.stop();
```

For a strategy that must not wait for the state lock, use this instead of
the snapshot block above:

```cpp
if (auto state = feed.try_ready_snapshot()) {
  // Consume state->trade and state->quote now. No network call on this thread.
}
// No value: skip this iteration. Do not spin or reuse an old snapshot.
```

This is a single try-lock, not a lock-free delivery queue. Use `snapshot()` for
diagnostics and handlers for event-by-event processing. `tools/verify.sh edge`
runs an offline four-reader stress test and installed-SDK WS scenarios. See
[protocol results and the bounded SI probe](docs/l1/EDGE.zh-CN.md).

`start()` is asynchronous. For every trade or quote, pass optional handlers
as the second and third constructor arguments (see the [example](examples/hybrid_smoke.cpp)).
They run on separate threads, can overlap, and must return promptly. A handler
can request shutdown with `stop()`; call it again on the owner thread to join
before destruction. Start and destroy only on the owner thread. A stopped client is single-use.
The quote worker waits for subscription confirmation, reuses one REST client
and waits at least one second **after** each response by default. While waiting
for confirmation, it reports `HybridFailure::SubscriptionTimeout` after the
configured interval from WS upgrade (default 10 seconds, zero disables). A request in
progress may complete before shutdown. Set `max_quotes` for a bounded session.

`trade_fresh` and `quote_fresh` age independently on every snapshot. By default
both source and local age must be under three seconds. `ready()` also rejects
a gap, overflow, failure or shutdown. The gap flag stays set across reconnect:
reconcile the missing interval separately and start a new session. Never use
the last sampled quote as a trade-time book or infer missing sizes.

Run `tools/verify.sh hybrid` from the repository root (Python 3, Tornado, Ninja,
GNU timeout). It builds Release, tests the SDK and credential selectors, runs
the local dual-protocol smoke and checks a million synthetic trades. For just
the six loopback scenarios on an existing build, run `python3 -I -B tools/hybrid/run.py`.
Neither command uses live credentials. See the [SI validation guide](docs/l1/HYBRID.zh-CN.md)
for scope, limits and Secret Service setup. For the optional desktop keyring, copy
[`config/hybrid.example.json`](config/hybrid.example.json) to `config/hybrid.json`
only if missing, then choose a local profile name. Never put a key in either file.

## Choosing a tick delivery path

Keep **direct callbacks** for short, nonblocking work. Set
`StreamConfig::busy_poll = true` before constructing the client only when
you can spare a logical CPU per active connection. For hybrid sessions use
`config.stream.busy_poll`. This checks local I/O readiness instead of sleeping;
it changes neither subscription count nor REST polling. Backoff still sleeps.
The default is off, with no additional CPU pinning. Rebuild consumers using
`StreamConfig` or `HybridConfig` against matching headers.

If strategy work would hold up reads, move it to one consumer thread.
[TickQueue](include/tickstream/tick_queue.hpp) owns the tick fields so that
the consumer never dereferences expired callback views. Wire these handlers
into your normal subscription and recovery logic:

```cpp
#include <tickstream/stream_client.hpp>
#include <tickstream/tick_queue.hpp>

tickstream::TickQueue trades(4096);  // outlive both threads
tickstream::StreamHandlers handlers;
handlers.on_tick = [&](const tickstream::Tick& tick) {
  if (!trades.try_push(tick)) return;  // gap already latched; never block or retry
};
handlers.on_warning = [&](const tickstream::Warning& w) {
  if (w.code == "ticks_lagged") trades.mark_gap();
};
handlers.on_connection = [&](const tickstream::ConnectionEvent& e) {
  if (e.phase == tickstream::ConnectionEvent::Phase::Disconnected) trades.mark_gap();
};
```

On the **single consumer**, check `trades.gap_detected()` even when the queue
is empty. If `trades.try_pop(row)` succeeds, recheck the gap and the age of
`row.recv_ts_ns` before using the `QueuedTick`. Check feed and error events
separately. A gap is a session-level signal, not a position in the queue.
Stop using the affected stream, join both sides and reconcile before starting
with a new queue. Draining the old queue does not clear the gap.

The queue rejects a full ring or a symbol/exchange longer than 32/16 bytes
without truncating or overwriting; see `dropped_full()` and
`dropped_oversize()`. Numeric tick fields are copied unchanged. The row owns
`symbol()` and `exch()` bytes, not raw JSON. No worker is started by the queue.
See the [tested consumer](tools/dispatch/dispatch.cpp) and
[WSS measurements](docs/l1/DISPATCH.zh-CN.md). On a shared machine, leave
`io_cpu_core = -1` and the consumer unpinned. Two successive scheduling
delays can add up on one tick. See the [same-tick breakdown and placement
tests](docs/l1/TAIL.zh-CN.md) before choosing dedicated cores.

## Threading model and lifecycle

- `StreamClient`: one I/O thread per client; handlers must not block. Configuration
  errors from `start()` are reported synchronously on the caller’s thread.
  `subscribe()`/`unsubscribe()` are thread-safe and non-blocking;
  subscriptions are ref-counted per `(channel, symbol)` and re-sent after
  reconnect. `stop()` from inside a handler requests shutdown without
  deadlocking; a later `stop()` or destructor from another thread joins.
  Restart or destroy the client outside its I/O thread. Calling `start()` from
  that thread has no effect. Restarting creates a fresh session without old
  subscriptions. Copy strings and spans before the handler returns.
- `RestClient`: synchronous and safe for concurrent calls from multiple
  threads; `CURL*` handles are pooled inside `CurlTransport`.
- Multi-connection fan-in: run one `StreamClient` per connection and push owned
  POD structs (never raw `string_view`/`span` views) into one `SpscRing<T>` per
  connection (see `tests/multi_connection_test.cpp` and
  `benchmarks/bench_multi_conn.cpp`).

## License and references

This project is distributed under the [MIT License](LICENSE). Its API design
and compatibility work reference the official [Tickstream Python SDK](https://github.com/Alx90s/tickstream-python/tree/1cd74c2ee7a4b9cd11a9c503d49ba029ee27f0ee)
and [Rust SDK](https://github.com/Alx90s/tickstream-rust/tree/498e01b723d7774c386f1bc765b5dac8ecec879c).
Each upstream SDK is MIT-licensed; their copyright and license text are included
in [third-party notices](THIRD_PARTY_NOTICES.md). See their respective
[Python license](https://github.com/Alx90s/tickstream-python/blob/1cd74c2ee7a4b9cd11a9c503d49ba029ee27f0ee/LICENSE)
and [Rust license](https://github.com/Alx90s/tickstream-rust/blob/498e01b723d7774c386f1bc765b5dac8ecec879c/LICENSE).
Their software licenses do not grant market-data redistribution rights. Review
the applicable [Tickstream terms](https://tick-stream.xyz/terms), exchange
terms, and account entitlements before using or sharing data.

## Layout

- `include/tickstream/` — public headers (`types.hpp`, `error.hpp`, `version.hpp`,
  `stream_client.hpp`, `rest_client.hpp`, `hybrid_client.hpp`, `tick_backfill.hpp`, `spsc_ring.hpp`, `tick_queue.hpp`,
  `detail/http_transport.hpp`)
- `src/` — library implementation, internal `util.hpp`, `frame_parser`, and
  `stream_engine`
- `tests/` — offline unit tests (parser, engine, SPSC ring, REST), loopback
  WebSocket integration/lifecycle/multi-connection tests, and POSIX loopback
  `CurlTransport` tests
- `examples/` — manual live smoke tools (`ts_smoke`, `ts_two_conn_smoke`)
- `benchmarks/` — Google Benchmark microbenchmarks, latency histograms, allocation probe, and
  multi-connection throughput benchmark (see `docs/PERFORMANCE.md`)
- `docs/` — performance measurements and notes
- `ref/` — read-only clones of the official Python/Rust SDKs (git-ignored)
