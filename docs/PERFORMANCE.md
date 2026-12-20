# Performance notes

Measured with `tools/verify.sh bench` (Release, g++ 15.2, `-O3 -DNDEBUG`,
Linux x86-64, 16 cores). Numbers are per-frame wall time for the in-process
parse benchmark (`benchmarks/bench_parse.cpp`); the host has CPU scaling
enabled so treat these as baselines, not guarantees.

| Frame | Size | Time per frame |
|---|---|---|
| `tick` (single print) | ~140 B | ~160 ns |
| `l3` (single order event) | ~250 B | ~285 ns |
| `book` (400 levels per side) | ~14 KB | ~10.1 µs |

Per-stage latency histogram (`./build/benchmarks/tickstream_latency_bench`, report-only,
all targets PASS on the baseline host):

| Stage | P50 | P99 | P99.9 | Target |
|---|---|---|---|---|
| `parse_tick` (bytes → ParsedFrame) | 171 ns | 238 ns | 683 ns | P99 ≤ 5 µs |
| `dispatch` (parsed Tick → handler) | 15 ns | 17 ns | 19 ns | P99 ≤ 1 µs |
| `e2e_tick` (engine on_text → callback) | 178 ns | 278 ns | 667 ns | P99 ≤ 20 µs, P99.9 ≤ 100 µs |
| `e2e_book400` (engine on_text → callback) | 10.2 µs | 12.3 µs | 14.8 µs | P99 ≤ 20 µs, P99.9 ≤ 100 µs |

## What was optimized

1. **Zero-allocation steady state.** `FrameParser` reuses its `ParsedFrame`
   storage (`levels`, `chain_rows`, `views` vectors keep their capacity across
   frames), so after the first frame of each shape no heap allocation happens on
   the parse path.
2. **Fast path for large `book` frames.** A 400-level-per-side book frame is
   ~2400 JSON tokens; simdjson on-demand traversal costs ~25–28 µs on it. The
   parser now scans `book` frames directly from the message buffer
   (`parse_book_fast`) and falls back to the on-demand parser on any unexpected
   form (pretty-printed JSON, escaped strings, unexpected keys). Level arrays
   use a compact scanner with a digit-pair / 8-digit SWAR digit reader
   (`consume_digits`) and fraction scaling by reciprocal multiply instead of
   division; `std::from_chars` is the fallback for exponents and >18-digit
   integers.
   The fast path was then rewritten to a branch-lean SWAR digit scanner: an
  8-byte load decides the digit run length with a SWAR non-digit mask
  (`nondigit_mask` + `__builtin_ctzll`), pads the tail with `'0'` and parses
  the 8-digit chunk in one integer formula (`parse_8digits`), scaling fractions
  by reciprocal multiply. Pricing numbers are ≤8 integer + ≤8 fraction digits, so
  each number is one SWAR step; whitespace, >8-digit runs, exponents and signs
  that the compact scanner does not cover fall back to the on-demand parser.
   Result: 400-level book frame 28.5 µs → ~10.1 µs (2.8× faster).
3. **Callback delivery.** Parsed values hold `std::string_view`/`std::span` into
   the receive buffer and parser storage; no string copies, no `std::string`
   allocations per frame. Strings are compared on `string_view`.

## Multi-connection experiment (two WebSocket connections)

`./build/benchmarks/tickstream_multi_conn_bench` runs a loopback server that
blasts 20,000 tick frames per connection and compares N independent
`StreamClient`s (one I/O thread each). Baseline on the same host:

| Connections | Messages | Elapsed | Aggregate | Per connection |
|---|---|---|---|---|
| 1 | 20,000 | 31.0 ms | 646k msg/s | 646k msg/s |
| 2 | 40,000 | 30.8 ms | 1.30M msg/s | 650k msg/s |
| 4 | 80,000 | 57.0 ms | 1.40M msg/s | 351k msg/s |

Two connections ≈ 2× aggregate throughput (each connection keeps its own single
thread busy); at four connections the host/server saturates and per-connection
throughput drops. Live check: `ts_two_conn_smoke ES NQ` connects two sockets on
the same key simultaneously (plan allows 2 connections), both receive `welcome`
with no errors.

## Known limits / next steps

- The 400-level `book` frame is ~10.1 µs (≈12 ns per price/size row); the
  remaining cost is the pointer dependency chain (load → SWAR mask → ctz →
  advance → next load). Getting it under 5 µs would need a different strategy
  (e.g. SIMD preprocessing of the whole level array, or a fixed-shape fast path
  tuned to the exchange's exact formatting) — not pursued: the P99 ≤ 5 µs
  JSON-parse target is met for typical frames (tick ~290 ns P99) and
  `e2e_book400` P99 is 12.3 µs, inside the 20 µs end-to-end target.
- The benchmark measures the parser in isolation; network, frame dispatch and
  the Boost.Beast receive loop are measured only through the manual smoke tool.
- Normalization (building the typed values) is folded into `parse_tick`; there
  is no separate ≤ 2 µs measurement because value construction happens inside
  the parser with no extra pass.
