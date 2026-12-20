# Changelog

## Unreleased

- Add optional local WebSocket busy polling and a bounded, owned `TickQueue`
  for single-producer/single-consumer handoff. Existing callbacks and blocking
  waits remain the default. Rebuild users of `StreamConfig` and `HybridConfig`.
  Compare the two choices independently with `tools/verify.sh dispatch`.

- Add `HybridClient::try_ready_snapshot()` for a single non-waiting read,
  and offline strategy and WebSocket latency checks (`tools/verify.sh edge`).
- Add opt-in REST protocol selection and the observed HTTP response version.
  Pool reuse now also requires matching protocol policies. Automatic negotiation
  remains the default; HTTP/3 requires a capable libcurl.

- Add opt-in `HybridClient::prepare()` for a one-shot root lookup before
  subscription. The first quote uses the same REST client. Existing
  `start()` calls do not perform any extra GET.
- Add per-attempt REST and WS timings, WS TLS resumption reporting, and
  optional REST TCP keepalive and idle-age limits. Rebuild users of
  `RestConfig`, `StreamHandlers` and `HybridConfig` with matching headers.

- Allow short-lived REST and hybrid clients to opt into a shared
  `RestConnectionPool`. Rebuild consumers of `RestConfig` and `HybridConfig`.
  Reduce request construction overhead and start POST on a fresh connection
  to avoid replay after a reused connection drops before the response.
- Decode the common ordered tick prefix without dispatching each key.
  Other layouts continue through the existing parser.

- Add an opt-in HybridClient for a single futures root. It combines streaming
  trades with independently aged REST bid/ask prices, 1s receive volumes and
  explicit data-gap handling. Rebuild consumers of the new HybridConfig.
- Discard pre-gap responses across reconnects without ignoring account refusals.
  Bound subscription waits, recover after future timestamps, and allow either
  hybrid callback to request shutdown without joining its own thread.
- Decode strict quotes in one pass. Reject ambiguous duplicate fields, conflicting
  tick windows and ambiguous clamp metadata in strict L1 mode.
- Add concurrent hybrid loopback stress tests, bounded timing summaries and an
  optional desktop Secret Service reference for the SI smoke tool.

- Add opt-in strict L1 quote and trade decoding, plus bounded recent-tick
  backfill with ordered overlap checks. Rebuild users of RestConfig and Quote.
- Respect connection-limit and reconnect cooldowns. Make L2 opt-in in
  ts_smoke and distinguish missing data from a failed subscription.

- Match compact keys directly and scan order-book levels with SSE2 where
  available. Retain less scratch memory and avoid rounding integer-valued
  decimal quantities through binary64.
- Fix callback restart/stop races, end batch dispatch on synchronous disconnect
  and cap reconnect delays before arithmetic can overflow.
- Add `RestClient::get_live_option_chain` without rerouting existing calls.
  Handle missing arrays, reject invalid live rows and avoid narrowing wraps.
  Reset pooled curl handles before dropping request storage.
- Batch SPSC copies in at most two spans. Validate per-connection delivery in
  loopback measurements and add steady-state allocation measurements.

## 0.1.1

### Fixed
- **Parser UB & precision**: fixed out-of-bounds read `kInvPow10[8]` in
  `parse_int_fast` for 8-digit integers; replaced inexact reciprocal scaling
  with 0-ULP exact Clinger IEEE-754 division; fixed `nondigit_mask` for bytes
  `>= 0x80`; guarded all fast-path loads against dirty padding; rejected
  invalid JSON numbers (`+`, trailing `.`, leading zeros, `nan`/`inf`);
  tolerated JSON `null` in option chain rows and optional frame fields; added
  `BookSide::Unknown` / `L3Action::Unknown` instead of silent default mapping.
- **Stream transport & lifecycle**: moved per-connection WebSocket, resolver,
  read buffer, and write queue into `shared_ptr<Connection>` (eliminating async
  UAF and dangling write buffers); broke `control_callback` reference cycle with
  `weak_ptr`; enforced TLS hostname verification (`host_name_verification`) with
  RFC 6066 literal-IP SNI guard; extracted real WebSocket close codes/reasons;
  ignored binary frames while updating liveness; fixed `stop()`/`start()`
  restart (`work_` re-arm), `io_thread_id_` race, `stop()`-from-callback
  deadlock, re-entrant timer arming, `ping_interval == 0` spin loop, and
  duplicate disconnect cascades via explicit state machine.
- **REST & libcurl**: replaced unsafe static `curl_global_cleanup()` with
  `std::call_once` init and transport-owned `CURL*` handle pool; wrapped C
  callbacks in `try/catch`; added response size cap, `100 Continue` header
  reset, `curl_slist_append` OOM safety, `CURLOPT_ERRORBUFFER`,
  `CONNECTTIMEOUT_MS`, `TCP_NODELAY`, `CAINFO`, and protocol restrictions;
  rejected all non-2xx responses and non-object JSON roots; validated missing /
  CRLF API keys and invalid `OptionRequest`; restricted automatic retries
  (exponential backoff, capped `Retry-After` sleep, including timeouts) strictly
  to idempotent `GET` requests (`POST` is never auto-retried).
- **CMake & CI**: removed `tickstream_dep_*` wrapper targets so repeated
  `find_package(tickstream CONFIG)` works; fixed `PROJECT_SOURCE_DIR`,
  `SameMinorVersion`, warning flags on all targets, `SYSTEM` simdjson includes,
  and `-fno-sanitize-recover=all` / `UBSAN_OPTIONS=halt_on_error=1`.

### Added
- Fast-path scanners for `tick`, `bbo`, and `l3`; selective `ParsedFrame::clear()`
  and zero-overhead templated `FrameParser::parse_message`.
- Zero-copy `on_text_padded()`, lock-free `AtomicStreamStats`, monotonic
  `recv_ts_ns`, `BookFrame::tsu`, `FlashEvent::price`/`size`,
  `Welcome::capabilities`, `StreamError::symbol`/`requires_plan`, `on_unknown`,
  `connect_timeout`, `tcp_nodelay`, `recv_buffer_bytes`, Linux thread name &
  CPU affinity hooks, TLS 1.3 session resumption, subscription deduplication and
  ref-counting, ping `id` echo, and exact liveness deadlines.
- `RestClient`: `get_raw`/`post_raw`, `GreeksFirstOrder`/`SecondOrder`/`ThirdOrder`,
  `L3Query::limit`, `BookHistory::history_clamped`, `RowField::Kind::Integer`,
  `Error::is_gated()`, `std::variant`-backed `Result<T>`, and movable handles.
- `SpscRing<T>`: cached peer indices, 128-byte cache-line isolation, `memcpy`
  raw aligned storage, `empty()`, `try_push_batch`/`try_pop_batch`, and
  capacity/underflow guards.
- Expanded test suite from 75 to 113 tests (exact price parity sweep, dirty
  padding, null/unknown-enum handling, WS close code/binary/liveness/overflow/header
  tests, REST validation/POST-no-retry tests, and POSIX loopback `CurlTransport`
  tests including concurrency).

## 0.1.0

- Initial stream value types, simdjson frame parser, `StreamClient`, `RestClient`,
  `SpscRing<T>`, CMake package install/export, benchmarks, and offline tests.
