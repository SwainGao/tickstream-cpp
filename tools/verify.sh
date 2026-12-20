#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-release}" in
  release)
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j
    ctest --test-dir build --output-on-failure
    ;;
  san)
    cmake -S . -B build-san -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer" \
      -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined" \
      -DCMAKE_SHARED_LINKER_FLAGS="-fsanitize=address,undefined"
    cmake --build build-san -j
    UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 ctest --test-dir build-san --output-on-failure
    ;;
  tsan)
    cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
      -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer" \
      -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread" \
      -DCMAKE_SHARED_LINKER_FLAGS="-fsanitize=thread"
    cmake --build build-tsan -j
    ctest --test-dir build-tsan --output-on-failure
    ;;
  hybrid)
    unset TICKSTREAM_API_KEY SSLKEYLOGFILE
    export no_proxy=127.0.0.1,localhost
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DTS_BUILD_REST=ON -DTS_BUILD_STREAM=ON -DTS_BUILD_TESTS=ON -DTS_BUILD_EXAMPLES=ON
    cmake --build build -j2
    ctest --test-dir build --output-on-failure
    python3 -I -B tools/hybrid/test_credentials.py
    python3 -I -B tools/hybrid/run.py
    timeout 90s build/tests/tickstream_hybrid_soak "${TS_SOAK_TRADES:-1000000}"
    ;;
  bench)
    cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j --target tickstream_bench tickstream_latency_bench tickstream_multi_conn_bench tickstream_allocations_bench tickstream_l1_bench
    ./build/benchmarks/tickstream_bench
    ./build/benchmarks/tickstream_latency_bench
    ./build/benchmarks/tickstream_multi_conn_bench
    ./build/benchmarks/tickstream_allocations_bench
    ./build/benchmarks/tickstream_l1_bench
    ;;
  *)
    echo "usage: $0 release|san|tsan|hybrid|bench" >&2
    exit 2
    ;;
esac
