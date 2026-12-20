# Changelog

## 0.1.0

- Stream value types for `ticks`, `book`/`bbo`, `l3`, `options`, `option_trades`,
  `flash` and control frames; zero-allocation simdjson on-demand frame parser
  with a SWAR fast path for large book snapshots.
- `StreamClient`: single I/O thread with pure callbacks, desired-state
  subscriptions (thread-safe, non-blocking), auto-reconnect with capped
  exponential backoff + optional jitter, automatic resubscribe, heartbeat pong
  and RTT probes, liveness timeout, bounded outbound queue, stop-from-callback
  safety, restart after stop.
- `RestClient`: synchronous market-data endpoints (symbols, public metrics,
  quote, ticks, l3, history ticks/book, options chain, 11 option history
  request types, expirations, strikes), official error envelope preserved
  (`code`/`status`/`message`/`requires_plan`/`your_request_types`),
  `Retry-After`/`X-History-*` metadata, optional retries on 5xx/transport
  errors, per-thread libcurl handle reuse.
- `SpscRing<T>`: bounded lock-free single-producer/single-consumer ring.
- CMake package with install/export (`find_package(tickstream CONFIG)`),
  optional stream/REST components, FetchContent deps with pinned hashes or
  system packages (`-DTS_USE_SYSTEM_DEPS=ON`).
- Offline fixture tests, loopback WebSocket integration/lifecycle tests,
  multi-connection fan-in test, parse benchmark, P50/P99/P99.9 latency
  histogram benchmark, multi-connection throughput benchmark.
