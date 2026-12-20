add_executable(tickstream_bench bench_parse.cpp)
target_include_directories(tickstream_bench PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(tickstream_bench PRIVATE tickstream simdjson::simdjson benchmark::benchmark)

add_executable(tickstream_latency_bench bench_latency.cpp)
target_include_directories(tickstream_latency_bench PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(tickstream_latency_bench PRIVATE tickstream simdjson::simdjson benchmark::benchmark)
