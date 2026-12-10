include("${proton_SOURCE_DIR}/cmake/dbms_glob_sources.cmake")

add_subdirectory(ClickHouse)
add_subdirectory(Splunk)
add_subdirectory(Syslog)
add_subdirectory(Datadog)
add_subdirectory(Netflow)

add_headers_and_sources(external_protocols ClickHouse)
add_headers_and_sources(external_protocols Splunk)
add_headers_and_sources(external_protocols Syslog)
add_headers_and_sources(external_protocols Datadog)
add_headers_and_sources(external_protocols Netflow)

add_object_library(external_protocols ClickHouse)

add_library(external_protocols ${external_protocols_headers} ${external_protocols_sources})

target_link_libraries(external_protocols PUBLIC clickhouse_common_io)

# Datadog gRPC protobuf stubs (agent.grpc.pb.h / agent_payload.grpc.pb.h) are generated into the build tree.
# Make them available to any target that consumes ExternalProtocols/Datadog headers.
if (TARGET dda_grpc_protos)
    target_link_libraries(external_protocols PUBLIC dda_grpc_protos)
endif()
