cmake_minimum_required(VERSION 3.24)
project(tickstream VERSION 0.1.0 LANGUAGES CXX)

option(TS_USE_SYSTEM_DEPS "Use system-installed third-party packages instead of FetchContent" OFF)
option(TS_BUILD_TESTS "Build tickstream tests" ON)
option(TS_BUILD_BENCHMARKS "Build tickstream benchmarks" ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

include(cmake/Dependencies.cmake)

add_library(tickstream
  src/version.cpp
  src/frame_parser.cpp
  src/stream_engine.cpp
  src/stream_client.cpp
  src/rest_client.cpp
  src/http_transport_curl.cpp
)
add_library(tickstream::tickstream ALIAS tickstream)

target_include_directories(tickstream
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_features(tickstream PUBLIC cxx_std_20)
find_package(Boost 1.81 REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)
find_package(CURL REQUIRED)
target_link_libraries(tickstream PRIVATE simdjson::simdjson Boost::headers OpenSSL::SSL OpenSSL::Crypto Threads::Threads CURL::libcurl)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(tickstream PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(ts_smoke examples/smoke.cpp)
target_link_libraries(ts_smoke PRIVATE tickstream::tickstream)

if(TS_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

if(TS_BUILD_BENCHMARKS)
  add_subdirectory(benchmarks)
endif()

