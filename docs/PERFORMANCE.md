# Performance notes

For reusable design decisions and lessons from these experiments, see the
[low-latency development guide](LOW_LATENCY_GUIDE.zh-CN.md).

## WebSocket delivery to a strategy

Run `tools/verify.sh dispatch --smoke` for the installed-SDK loopback control,
or omit `--smoke` to compare blocking vs. busy I/O and direct vs. SPSC
delivery. [WSS results and CPU costs](l1/DISPATCH.zh-CN.md) measure through
strategy entry, not just frame parse time. The [tail study](l1/TAIL.zh-CN.md)
separates host scheduling from parsing on the slowest individual tick.
`tools/verify.sh tails` takes explicit CPU choices and an output file.
`tools/verify.sh pair` checks the cross-host probe using offline fixtures only.

## REST reuse and ordered tick decoding

See the [comparison against 289efc9](l1/LATENCY.zh-CN.md) for the next
iteration. Run `tools/verify.sh reuse` for the offline REST experiment.

## 2026-12-20 · same-harness comparison of 289efc9 against e7b5cd1

Five alternating rounds, medians. The units here are **CPU time per operation**
for parsing and SPSC, **elapsed time per sample** for callback latency, and
**delivered ticks per second** for local WebSockets.

| CPU time (ns) | e7b5cd1 | Current | Reduction |
|---|---:|---:|---:|
| Tick | 96.16 | 71.20 | 26.0% |
| BBO | 109.29 | 77.37 | 29.2% |
| L3 | 196.76 | 133.03 | 32.4% |
| Book400 | 12,230.99 | 6,597.63 | 46.1% |
| Book400Short | 11,235.71 | 7,965.79 | 29.1% |
| Batch (3 frames) | 628.07 | 591.74 | 5.8% |
| SPSC single | 4.75 | 4.75 | flat |
| SPSC batch (63 items) | 46.16 | 27.67 | 40.1% |

| In-process latency (ns) | P50 old → new | P99 old → new | P99.9 old → new |
|---|---:|---:|---:|
| Parse Tick | 109 → 84 | 130 → 110 | 184 → 170 |
| Empty dispatch | 15 → 15 | 16 → 16 | 18 → 18 |
| Tick to handler | 139 → 109 | 158 → 130 | 215 → 182 |
| Book400 to handler | 12,312 → 6,665 | 14,940 → 9,146 | 21,308 → 15,389 |
| L3 to handler | 242 → 175 | 270 → 244 | 363 → 306 |

All five runs met the existing P99/P99.9 targets. Extremes did not improve
uniformly: the median of the five L3 maxima rose from 18.03 to 26.92 µs;
the largest Book400 observation was 179.54 µs in the new build. These tests
do not establish a worst-case bound.

| Loopback clients | e7b5cd1 msg/s | Current msg/s | Median change |
|---:|---:|---:|---:|
| 1 | 908,125 | 971,714 | +7.0% |
| 2 | 1,629,498 | 1,721,967 | +5.7% |
| 4 | 2,957,196 | 3,047,415 | +3.1% |

All runs delivered their full counts. Ranges overlap; the four-client result
in particular is too noisy to establish a sustained throughput improvement.

| Allocation probe | e7b5cd1 | Current |
|---|---:|---:|
| Book400 first parse / retained level storage | 1 / 45,696 B | 1 / 16,384 B |
| Subsequent 10,000 Book400 messages | 0 calls | 0 calls |
| StreamEngine construction, short key + empty hooks | 1 / 65,536 B | 0 / 0 B |
| REST 50,000 historical ticks | 34 / 55,918,658 B | 17 / 48,278,579 B |

The engine no longer eagerly reserves a second receive buffer. The Beast
buffer still belongs to the connection. The level vector grows geometrically
beyond its initial estimate and is released with the engine on shutdown.

### Reproduce the comparison

The [five round measurements](performance-2026-12-20.csv) compare production
sources at `e7b5cd1` with `289efc9`, using **the same 289efc9 benchmark
sources** in both builds. Both used C++20 Release,
`-O3 -DNDEBUG`, simdjson 5.4.1, Google Benchmark 1.9.5. CPU frequency scaling
was enabled. Run after other builds finish; these are not real-time guarantees.

```bash
base=$(mktemp -d)
git archive e7b5cd1 | tar -x -C "$base"
then=$(mktemp -d)
git archive 289efc9 | tar -x -C "$then"
cp "$then"/benchmarks/* "$base/benchmarks/"
cmake -S "$base" -B "$base/out" -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake -S "$then" -B "$then/out" -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build "$base/out" -j4
cmake --build "$then/out" -j4
for i in 1 2 3 4 5; do
  pair=("$base/out" "$then/out")
  if (( i % 2 == 0 )); then pair=("$then/out" "$base/out"); fi
  for d in "${pair[@]}"; do
    taskset -c 4 "$d/benchmarks/tickstream_bench"
    taskset -c 4 "$d/benchmarks/tickstream_latency_bench"
    taskset -c 0,2,4,6,12,14,16,17 "$d/benchmarks/tickstream_multi_conn_bench"
  done
done
"$base/out/benchmarks/tickstream_allocations_bench"
"$then/out/benchmarks/tickstream_allocations_bench"
```

Substitute available CPUs on another host. Report the median of the five CPU
times for each microbenchmark and of the five per-run percentiles for latency.
The histograms use 2,000 warmups and 300,000 samples (100,000 for Book400).
`e2e_*` includes the unpadded input copy, parsing, stats and a trivial handler
inside `StreamEngine::on_text`; it excludes the socket, TLS and exchange.
`dispatch` is the empty-handler control including clock overhead.
Book400 contains 400 levels **per side** with six fractional digits; Short
uses the same values with trailing zeros removed. Batch is a JSON array
of one Tick, one BBO and one L3. SPSC measurements are same-thread push
plus pop, single slot or 63 uint64 values with wrap-around.

Loopback uses plain WebSockets, prebuilt frames, one I/O thread per client and
20,000 ticks per connection. All welcomes must arrive before timing starts.
Each client must receive its full count with zero parser and handler errors;
the last completion sets the elapsed time. The previous harness waited for connection
events rather than welcome frames, used one shared counter and could report
incomplete runs as successful.

The allocation probe counts ordinary C++ new/new[] calls on the invoking
thread, excluding C malloc and over-aligned allocations. The REST case injects
a 3,100,039-byte response with 512 bytes of extra capacity. Cumulative bytes
are neither peak RSS nor wire traffic. Warm steady state assumes the working
set no longer grows; larger books can still increase retained storage.

### Architecture and component choices

* Keep a single writer per connection. Transport owns the padded read buffer;
  the protocol engine owns the parser and dispatches directly. Session IDs
  fence late shutdown requests. Cross-thread users must own their data before
  the callback returns. Use one bounded SPSC queue per connection, and check
  each returned push count; a short push requires an explicit caller policy.
* The baseline Book400 `perf record` run attributed 99.29% of sampled user
  cycles to `JsonScanner::levels_array`. The scanner now checks groups of
  16 bytes and reuses delimiter positions only when the digit mask matches.
  Separators and leading zeros are checked on each row. Other widths, signs,
  exponents and non-SSE2 builds use scalar parsing. The
  [simdjson On-Demand](https://github.com/simdjson/simdjson) fallback handles
  alternate object layouts. Retain single division, not reciprocal scaling,
  for correctly rounded common prices under FE_TONEAREST; compare the
  [fast_float rounding discussion](https://github.com/fastfloat/fast_float#floating-point-rounding-mode).
* [Folly ProducerConsumerQueue](https://github.com/facebook/folly/blob/main/folly/ProducerConsumerQueue.h)
  also isolates indices and caches peer progress. Our existing queue already
  has those properties and preserves partial batch operations. Splitting a
  wrapped batch into at most two copies targets the measured work directly.
* Keep `std::vector` and reuse capacity; the steady-state probe found no
  ordinary C++ allocation in the repeated book workload. A second object pool
  or an allocator such as [oneTBB scalable_allocator](https://github.com/uxlfoundation/oneTBB/blob/master/include/oneapi/tbb/scalable_allocator.h)
  would not eliminate work in that loop. These are design comparisons, not
  head-to-head library benchmarks. No new runtime dependency was introduced.

---

## Historical measurements through e7b5cd1

The following record predates the current scanner and benchmark harness.
Compare versions using the same-harness data above, not across sections.

Measured with `tools/verify.sh bench` (Release, g++ 15.2, `-O3 -DNDEBUG`,
Linux x86-64, 20 logical CPUs with CPU scaling enabled). Treat these as
reproducible baselines on this host rather than hard real-time guarantees.

### Before vs. After Optimization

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

### Multi-connection throughput (`tickstream_multi_conn_bench`)

Loopback WebSocket server blasting 20,000 tick frames per connection to N
independent `StreamClient` instances (one I/O thread each):

| Connections | Messages | Baseline Aggregate | After Aggregate | After Per-Conn |
|---:|---:|---:|---:|---:|
| 1 | 20,000 | 819,793 msg/s | **842,310 msg/s** | 842,310 msg/s |
| 2 | 40,000 | 1,620,356 msg/s | **1,635,803 msg/s** | 817,901 msg/s |
| 4 | 80,000 | 2,894,137 msg/s | **2,784,680 msg/s** | 696,170 msg/s |

### What was optimized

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
