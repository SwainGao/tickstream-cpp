cmake_minimum_required(VERSION 3.24)
project(tickstream VERSION 0.1.0 LANGUAGES CXX)

option(TS_USE_SYSTEM_DEPS "Use system-installed third-party packages instead of FetchContent" OFF)
option(TS_BUILD_STREAM "Build the WebSocket streaming client (Boost.Beast + OpenSSL)" ON)
option(TS_BUILD_REST "Build the REST client (libcurl)" ON)
option(TS_BUILD_TESTS "Build tickstream tests" ON)
option(TS_BUILD_BENCHMARKS "Build tickstream benchmarks" ON)
option(TS_BUILD_EXAMPLES "Build the manual smoke tools" ON)

if(PROJECT_IS_TOP_LEVEL)
  set(CMAKE_CXX_STANDARD 20)
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)
  if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
  endif()
endif()

include(cmake/Dependencies.cmake)

set(TS_SOURCES
  src/version.cpp
  src/frame_parser.cpp
)
set(TS_DEPS)

if(TS_USE_SYSTEM_DEPS)
  # Already located by cmake/Dependencies.cmake.
  list(APPEND TS_DEPS simdjson::simdjson)
endif()

if(TS_BUILD_STREAM OR TS_BUILD_REST)
  find_package(Threads REQUIRED)
  list(APPEND TS_DEPS Threads::Threads)
endif()

if(TS_BUILD_STREAM)
  list(APPEND TS_SOURCES src/stream_engine.cpp src/stream_client.cpp)
  find_package(Boost 1.81 REQUIRED)
  find_package(OpenSSL REQUIRED)
  list(APPEND TS_DEPS Boost::headers OpenSSL::SSL OpenSSL::Crypto)
endif()

if(TS_BUILD_REST)
  list(APPEND TS_SOURCES src/rest_client.cpp src/http_transport_curl.cpp src/tick_backfill.cpp)
  find_package(CURL REQUIRED)
  list(APPEND TS_DEPS CURL::libcurl)
endif()

if(TS_BUILD_STREAM AND TS_BUILD_REST)
  list(APPEND TS_SOURCES src/hybrid_client.cpp src/quote_poller.cpp)
endif()

if(TS_USE_SYSTEM_DEPS)
  set(TS_SIMDJSON_INCLUDE_DIRS "")
else()
  # Compile the simdjson amalgamated source into libtickstream so installed
  # consumers need no separate simdjson package. Internal TUs still use the
  # modular headers for fast compilation.
  set(TS_SIMDJSON_CPP ${simdjson_SOURCE_DIR}/singleheader/simdjson.cpp)
  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    set_source_files_properties(${TS_SIMDJSON_CPP} PROPERTIES COMPILE_OPTIONS "-w")
  endif()
  list(APPEND TS_SOURCES ${TS_SIMDJSON_CPP})
  set(TS_SIMDJSON_INCLUDE_DIRS ${simdjson_SOURCE_DIR}/include)
endif()

add_library(tickstream ${TS_SOURCES})
add_library(tickstream::tickstream ALIAS tickstream)

target_include_directories(tickstream
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)
if(TS_SIMDJSON_INCLUDE_DIRS)
  target_include_directories(tickstream SYSTEM PRIVATE ${TS_SIMDJSON_INCLUDE_DIRS})
endif()
target_compile_features(tickstream PUBLIC cxx_std_20)
target_link_libraries(tickstream PRIVATE ${TS_DEPS})
target_compile_definitions(tickstream
  PUBLIC
    TS_HAS_STREAM=$<BOOL:${TS_BUILD_STREAM}>
    TS_HAS_REST=$<BOOL:${TS_BUILD_REST}>
  PRIVATE
    TS_VERSION_STRING="${PROJECT_VERSION}"
)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(tickstream PRIVATE -Wall -Wextra -Wpedantic)
elseif(MSVC)
  target_compile_options(tickstream PRIVATE /W4)
endif()

if(TS_BUILD_EXAMPLES AND TS_BUILD_STREAM AND TS_BUILD_REST)
  add_executable(ts_hybrid_smoke examples/hybrid_smoke.cpp)
  target_link_libraries(ts_hybrid_smoke PRIVATE tickstream::tickstream)
  add_executable(ts_smoke examples/smoke.cpp)
  target_link_libraries(ts_smoke PRIVATE tickstream::tickstream)
  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(ts_hybrid_smoke PRIVATE -Wall -Wextra -Wpedantic)
    target_compile_options(ts_smoke PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endif()
if(TS_BUILD_EXAMPLES AND TS_BUILD_STREAM)
  add_executable(ts_two_conn_smoke examples/two_connection_smoke.cpp)
  target_link_libraries(ts_two_conn_smoke PRIVATE tickstream::tickstream)
  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(ts_two_conn_smoke PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endif()

if(TS_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

if(TS_BUILD_BENCHMARKS)
  add_subdirectory(benchmarks)
endif()

# ---------------------------------------------------------------------------
# Install / find_package(tickstream CONFIG)
# ---------------------------------------------------------------------------
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
install(TARGETS tickstream EXPORT tickstreamTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
  LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
  RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT tickstreamTargets NAMESPACE tickstream::
  FILE tickstreamTargets.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/tickstream)
configure_package_config_file(
  cmake/tickstreamConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/tickstreamConfig.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/tickstream)
write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/tickstreamConfigVersion.cmake
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMinorVersion)
install(FILES
  ${CMAKE_CURRENT_BINARY_DIR}/tickstreamConfig.cmake
  ${CMAKE_CURRENT_BINARY_DIR}/tickstreamConfigVersion.cmake
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/tickstream)
