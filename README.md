# tickstream-cpp

C++20 client for Tickstream market data (CME futures and options).

Status: work in progress. Implemented:

- public value types for every streaming frame (`types.hpp`)
- zero-allocation simdjson on-demand frame parser (`frame_parser`)
- WebSocket streaming client (`StreamClient`) on Boost.Beast: single I/O thread,
  pure callbacks, desired-state subscriptions, auto-reconnect with capped
  exponential backoff, auto-resubscribe, heartbeat pong + RTT probes
- REST client (`RestClient`) on libcurl covering the market-data endpoints
  (symbols, quote, ticks, l3, history ticks/book, public metrics, options chain,
  the 11 option-history request types, expirations, strikes)
- `SpscRing<T>`: bounded lock-free single-producer/single-consumer ring for
  fan-in from multiple connection threads
- offline fixtures + unit tests, loopback WebSocket integration and lifecycle
  tests, multi-connection fan-in test, parse and latency benchmarks, manual live
  smoke tools `ts_smoke` and `ts_two_conn_smoke`

## Build

```sh
cmake -S . -B build -G Ninja          # FetchContent pulls simdjson/googletest/benchmark
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Options: `-DTS_USE_SYSTEM_DEPS=ON` uses system packages, `-DTS_BUILD_TESTS=OFF`,
`-DTS_BUILD_BENCHMARKS=OFF`.

`tools/verify.sh release|san|tsan|bench` runs the build/test, sanitizer
(ASan+UBSan), TSan or benchmark variant. Tests are fully offline: the stream
transport is exercised against an in-process loopback WebSocket server and the
REST client against a fake HTTP transport replaying recorded fixtures.

## Consuming the installed package

```sh
cmake --install build --prefix /path/to/prefix
# consumer:
find_package(tickstream 0.1 CONFIG REQUIRED)
target_link_libraries(app PRIVATE tickstream::tickstream)
```

The FetchContent build compiles simdjson into `libtickstream.a`, so consumers
only need Boost headers, OpenSSL and libcurl (plus libtickstream). With
`-DTS_USE_SYSTEM_DEPS=ON` the package config also runs `find_dependency(simdjson)`.

Component switches: `-DTS_BUILD_STREAM=OFF`, `-DTS_BUILD_REST=OFF`,
`-DTS_BUILD_TESTS=OFF`, `-DTS_BUILD_BENCHMARKS=OFF`, `-DTS_BUILD_EXAMPLES=OFF`.

## Threading model and lifecycle

- `StreamClient`: one I/O thread per client; all handlers run on it. Callbacks
  must not block. `subscribe()`/`unsubscribe()` are thread-safe and post to the
  I/O thread; subscriptions are desired state and are re-sent after reconnect.
  `stop()` from inside a handler requests shutdown without deadlocking; a later
  `stop()`/destructor from another thread joins. `start()` after `stop()`
  reconnects fresh (subscriptions do not survive).
- `RestClient`: synchronous and safe for concurrent calls from multiple
  threads; libcurl easy handles are reused per thread.
- Multi-connection fan-in: run one `StreamClient` per connection (each has its
  own I/O thread) and hand parsed values to a single consumer through one
  `SpscRing<T>` per connection (see `tests/multi_connection_test.cpp` and
  `benchmarks/bench_multi_conn.cpp`).

## Layout

- `include/tickstream/` — public headers (`types.hpp`, `error.hpp`, `version.hpp`)
- `src/` — implementation and the internal frame parser
- `tests/` — offline protocol fixture tests
- `examples/smoke.cpp` — manual live smoke tool (`ts_smoke`)
- `examples/two_connection_smoke.cpp` — two-connection live smoke (`ts_two_conn_smoke`)
- `benchmarks/` — Google Benchmark parse baselines and the P50/P99/P99.9 latency histogram benchmark (see `docs/PERFORMANCE.md`)
- `docs/` — performance notes
- `ref/` — read-only clones of the official Python/Rust SDKs (not committed)
