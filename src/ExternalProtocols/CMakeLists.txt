include("${proton_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

add_subdirectory(ClickHouse)
add_subdirectory(Splunk)

add_headers_and_sources(external_protocols ClickHouse)
add_headers_and_sources(external_protocols Splunk)

add_object_library(external_protocols ClickHouse)

add_library(external_protocols ${external_protocols_headers} ${external_protocols_sources})

target_link_libraries(external_protocols PUBLIC clickhouse_common_io)
