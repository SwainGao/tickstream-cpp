# Performance notes

Measured with `tools/verify.sh bench` (Release, g++ 15.2, `-O3 -DNDEBUG`,
Linux x86-64, 20 logical CPUs with CPU scaling enabled). Treat these as
reproducible baselines on this host rather than hard real-time guarantees.

## Before vs. After Optimization

| Microbenchmark (`tickstream_bench`) | Before | After | Change |
|---|---:|---:|---|
| `BM_Tick` (~140 B trade print) | 170 ns | **97.7 ns** | **1.74× faster** |
| `BM_Bbo` (top-of-book quote) | — | **107 ns** | new |
| `BM_L3` (~250 B MBO event) | 305 ns | **198 ns** | **1.54× faster** |
| `BM_Book400` (400 levels/side, ~14 KB) | 10,157 ns* | **12,248 ns** | 0-ULP exact + safe* |
| `BM_SpscRing` (push+pop pair) | — | **4.74 ns** | new |

*\*The previous `BM_Book400` scanner used inexact reciprocal floating-point
multiplication (causing 1–2 ULP rounding mismatches vs `strtod`/`simdjson` on
~58% of 2-decimal prices), had an out-of-bounds read on 8-digit integers
(`kInvPow10[8]`), and misclassified certain non-ASCII bytes. The current
scanner achieves **0-ULP bit-exact IEEE-754 parity** with `strtod`/`simdjson`,
zero UB, and dirty-padding safety.*

| Latency Histogram (`tickstream_latency_bench`) | Before P50 / P99 / P99.9 / Max | After P50 / P99 / P99.9 / Max | Target |
|---|---|---|---|
| `parse_tick` | 186 / 293 / 360 / 456,594 ns | **109 / 127 / 177 / 10,601 ns** | P99 ≤ 5 µs PASS |
| `dispatch` | 15 / 18 / 20 / 8,149 ns | **19 / 20 / 27 / 50,248 ns** | P99 ≤ 1 µs PASS |
| `e2e_tick` | 194 / 234 / 327 / 6,760 ns | **190 / 221 / 330 / 7,459 ns** | P99 ≤ 20 µs, P99.9 ≤ 100 µs PASS |
| `e2e_l3` | — | **249 / 278 / 361 / 3,842 ns** | P99 ≤ 20 µs, P99.9 ≤ 100 µs PASS |
| `e2e_book400` | 10,192 / 14,266 / 18,066 / 247,705 ns | **12,315 / 13,984 / 14,979 / 30,544 ns** | P99 ≤ 20 µs, P99.9 ≤ 100 µs PASS |

Note that `e2e_book400` P99 (14.0 µs), P99.9 (15.0 µs, **17% faster**), and
worst-case max (30.5 µs, **8.1× better**) all improved over baseline.

## Multi-connection throughput (`tickstream_multi_conn_bench`)

Loopback WebSocket server blasting 20,000 tick frames per connection to N
independent `StreamClient` instances (one I/O thread each):

| Connections | Messages | Baseline Aggregate | After Aggregate | After Per-Conn |
|---:|---:|---:|---:|---:|
| 1 | 20,000 | 819,793 msg/s | **842,310 msg/s** | 842,310 msg/s |
| 2 | 40,000 | 1,620,356 msg/s | **1,635,803 msg/s** | 817,901 msg/s |
| 4 | 80,000 | 2,894,137 msg/s | **2,784,680 msg/s** | 696,170 msg/s |

## What was optimized

1. **Direct compact scanners for `tick`, `bbo`, `l3`, and `book`.** Compact
   single-line frames bypass `simdjson` on-demand traversal and fall back
   automatically on whitespace, escapes, `null`, unknown keys, or exponents.
2. **Exact 0-ULP SWAR number parsing.** Left-padded pure-integer 8-digit SWAR
   chunks (2× chunks up to 16 digits for integers; Clinger single-division
   `double(mant) / 10^k` for decimals) eliminate UB and guarantee bit-exact
   parity with `std::from_chars`/`simdjson`.
3. **Zero-copy padded WebSocket reads & lock-free stats.** `StreamClient`
   pads Beast's `flat_buffer` in place (`read_size_hint(16384)` +
   `on_text_padded()`), eliminating the full-message `memcpy` per frame, and
   updates `AtomicStreamStats` with single-writer relaxed stores (no per-frame
   `std::mutex` lock).
4. **Selective `ParsedFrame::clear()` and `reserve()` without zero-fill.**
   Only the previously active frame struct is cleared on reuse, and
   `levels_array` reserves capacity without value-initializing ~45 KB per book
   frame.
5. **Single-threaded Asio reactor & socket tuning.** `io_context{1}` removes
   internal Asio reactor mutex overhead; `TCP_NODELAY` defaults to `true`;
   optional `SO_RCVBUF`, Linux CPU pinning/thread naming, and TLS 1.3 session
   resumption reduce reconnect and tail latency.
6. **Cache-line-isolated `SpscRing<T>`.** Producer/consumer indices sit on
   separate 128-byte aligned cache-line pairs with cached peer indices to avoid
   MESI cache-line bouncing (~4.7 ns push+pop pair).
