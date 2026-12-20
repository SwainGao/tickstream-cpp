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
- offline fixtures + unit tests for parser, stream protocol engine and REST
  client; parse benchmark; manual live smoke tool `ts_smoke`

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

## Layout

- `include/tickstream/` — public headers (`types.hpp`, `error.hpp`, `version.hpp`)
- `src/` — implementation and the internal frame parser
- `tests/` — offline protocol fixture tests
- `examples/smoke.cpp` — manual live smoke tool (`ts_smoke`)
- `benchmarks/` — Google Benchmark parse baselines and the P50/P99/P99.9 latency histogram benchmark (see `docs/PERFORMANCE.md`)
- `docs/` — performance notes
- `ref/` — read-only clones of the official Python/Rust SDKs (not committed)
