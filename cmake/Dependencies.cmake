# Third-party dependencies for tickstream-cpp.
#
# Default: FetchContent pulls simdjson, GoogleTest and Google Benchmark.
# -DTS_USE_SYSTEM_DEPS=ON: use find_package for every dependency instead.
#
# Boost (Beast/Asio), OpenSSL and libcurl are always located with
# find_package when the streaming / REST components are built; they are
# large toolchains and are expected to be installed on the system.

include(FetchContent)

set(TS_SIMDJSON_TAG "v5.4.1" CACHE STRING "simdjson tag for FetchContent")
set(TS_GTEST_TAG "v1.18.0" CACHE STRING "googletest tag for FetchContent")
set(TS_BENCHMARK_TAG "v1.9.5" CACHE STRING "google benchmark tag for FetchContent")

if(TS_USE_SYSTEM_DEPS)
  find_package(simdjson CONFIG REQUIRED)
  if(TS_BUILD_TESTS)
    find_package(GTest CONFIG REQUIRED)
  endif()
  if(TS_BUILD_BENCHMARKS)
    find_package(benchmark CONFIG REQUIRED)
  endif()
else()
  FetchContent_Declare(
    simdjson
    URL "https://github.com/simdjson/simdjson/archive/refs/tags/${TS_SIMDJSON_TAG}.tar.gz"
    URL_HASH SHA256=69441a278d01f834d3af21b6298ed7943afebfd04053b3830d584b2c4149f646
    SYSTEM
    EXCLUDE_FROM_ALL
  )
  set(SIMDJSON_DEVELOPER_MODE OFF CACHE BOOL "" FORCE)
  set(SIMDJSON_BUILD_STATIC ON CACHE BOOL "" FORCE)
  set(SIMDJSON_JUST_LIBRARY ON CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(simdjson)

  if(TS_BUILD_TESTS)
    FetchContent_Declare(
      googletest
      URL "https://github.com/google/googletest/archive/refs/tags/${TS_GTEST_TAG}.tar.gz"
      URL_HASH SHA256=6e3191c1455468b3fc35a417fb565c1c5071aee1b7e7f85e30cf48a98d37d8b5
      SYSTEM
      EXCLUDE_FROM_ALL
    )
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
  endif()

  if(TS_BUILD_BENCHMARKS)
    FetchContent_Declare(
      benchmark
      URL "https://github.com/google/benchmark/archive/refs/tags/${TS_BENCHMARK_TAG}.tar.gz"
      URL_HASH SHA256=9631341c82bac4a288bef951f8b26b41f69021794184ece969f8473977eaa340
      SYSTEM
      EXCLUDE_FROM_ALL
    )
    set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
    set(BENCHMARK_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(benchmark)
  endif()
endif()
