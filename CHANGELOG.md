# Changelog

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
