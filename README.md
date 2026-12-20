# tickstream-cpp

C++20 low-latency client for Tickstream market data (CME futures and options).

## Highlights

- **Public value types** for every streaming frame (`types.hpp`), including
  `BookSide::Unknown` / `L3Action::Unknown`, local monotonic `recv_ts_ns`,
  `BookFrame::tsu`, `FlashEvent::price`/`size`, `Welcome::capabilities`, and
  `StreamError::symbol`/`requires_plan`.
- **Zero-allocation frame parser** (`src/frame_parser.{hpp,cpp}`) with compact
  direct fast paths for `tick`, `bbo`, `l3`, and `book` frames, exact 0-ULP
  Clinger IEEE-754 number parsing, non-ASCII-safe SWAR digit scanning, dirty-padding
  safety, JSON `null` tolerance, and full RFC 8259 `simdjson` on-demand fallback.
- **WebSocket streaming client** (`StreamClient`) on Boost.Beast:
  - Single `io_context{1}` I/O thread with optional Linux thread name & CPU pinning
  - `shared_ptr<Connection>` transport lifetime (zero async UAF / dangling writes)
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
    `l3`, `history/ticks`, `history/book`, `options/chain`, 14 `OptionRequest`
    row types, `expirations`, `strikes`) plus generic `get_raw`/`post_raw`
  - Safe `std::call_once` global init, pooled `CURL*` handles owned by the
    transport, exception-safe callbacks, response size cap, `100 Continue` header
    reset, `CURLOPT_ERRORBUFFER`, `CONNECTTIMEOUT_MS`, `TCP_NODELAY`, protocol
    restriction, and custom CA bundle support
  - Strict non-2xx error handling, root JSON validation, `ErrorCategory::Config`
    validation (missing/CRLF API key, invalid `OptionRequest`), `Error::is_gated()`,
    64-bit integer preservation in `RowField`, exponential backoff retries with
    capped `Retry-After` sleep on idempotent `GET` only (`POST` is never retried)
- **`SpscRing<T>`**: bounded lock-free single-producer/single-consumer ring with
  cache-line-separated producer/consumer indices, cached peer indices, `memcpy`
  raw aligned storage, batch push/pop, and overflow/underflow guards.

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

`tools/verify.sh release|san|tsan|bench` runs the Release tests, ASan+UBSan
(with `-fno-sanitize-recover=all` and `halt_on_error=1`), TSan, or benchmarks.
All 113 automated tests are offline (fixture replay, loopback WebSocket, and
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

## Threading model and lifecycle

- `StreamClient`: one I/O thread per client; all handlers run on it and must
  not block. `subscribe()`/`unsubscribe()` are thread-safe and non-blocking;
  subscriptions are ref-counted per `(channel, symbol)` and re-sent after
  reconnect. `stop()` from inside a handler requests shutdown without
  deadlocking; a later `stop()` or destructor from another thread joins.
  `start()` after `stop()` reconnects fresh (subscriptions do not survive).
- `RestClient`: synchronous and safe for concurrent calls from multiple
  threads; `CURL*` handles are pooled inside `CurlTransport`.
- Multi-connection fan-in: run one `StreamClient` per connection and push owned
  POD structs (never raw `string_view`/`span` views) into one `SpscRing<T>` per
  connection (see `tests/multi_connection_test.cpp` and
  `benchmarks/bench_multi_conn.cpp`).

## Layout

- `include/tickstream/` — public headers (`types.hpp`, `error.hpp`, `version.hpp`,
  `stream_client.hpp`, `rest_client.hpp`, `spsc_ring.hpp`,
  `detail/http_transport.hpp`)
- `src/` — library implementation, internal `util.hpp`, `frame_parser`, and
  `stream_engine`
- `tests/` — offline unit tests (parser, engine, SPSC ring, REST), loopback
  WebSocket integration/lifecycle/multi-connection tests, and POSIX loopback
  `CurlTransport` tests
- `examples/` — manual live smoke tools (`ts_smoke`, `ts_two_conn_smoke`)
- `benchmarks/` — Google Benchmark microbenchmarks, latency histograms, and
  multi-connection throughput benchmark (see `docs/PERFORMANCE.md`)
- `docs/` — performance measurements and notes
- `ref/` — read-only clones of the official Python/Rust SDKs (git-ignored)
