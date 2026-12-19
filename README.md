# tickstream-cpp

C++20 client for Tickstream market data (CME futures and options).

Status: work in progress. Currently implemented: public value types for every
streaming frame and a zero-allocation simdjson on-demand frame parser with
offline fixture tests and a parse benchmark. WebSocket streaming client and
REST client are next.

## Build

```sh
cmake -S . -B build -G Ninja          # FetchContent pulls simdjson/googletest/benchmark
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Options: `-DTS_USE_SYSTEM_DEPS=ON` uses system packages, `-DTS_BUILD_TESTS=OFF`,
`-DTS_BUILD_BENCHMARKS=OFF`.

`tools/verify.sh release|san|bench` runs the build/test, sanitizer or benchmark
variant.

## Layout

- `include/tickstream/` — public headers (`types.hpp`, `error.hpp`, `version.hpp`)
- `src/` — implementation and the internal frame parser
- `tests/` — offline protocol fixture tests
- `benchmarks/` — Google Benchmark parse baselines
- `ref/` — read-only clones of the official Python/Rust SDKs (not committed)
