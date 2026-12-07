
set(OPEN_TELEMETRY_PROTO
    opentelemetry/proto/common/v1/common.proto
    opentelemetry/proto/resource/v1/resource.proto
    opentelemetry/proto/logs/v1/logs.proto
    opentelemetry/proto/metrics/v1/metrics.proto
    opentelemetry/proto/trace/v1/trace.proto
    opentelemetry/proto/collector/logs/v1/logs_service.proto
    opentelemetry/proto/collector/metrics/v1/metrics_service.proto
    opentelemetry/proto/collector/trace/v1/trace_service.proto
)

PROTOBUF_GENERATE_GRPC_CPP(opentelemetry_proto_sources opentelemetry_proto_headers ${OPEN_TELEMETRY_PROTO})

add_headers_and_sources(opentelemetry .)

add_library(opentelemetry
    ${opentelemetry_proto_headers}
    ${opentelemetry_proto_sources}
    ${opentelemetry_headers}
    ${opentelemetry_sources}
)
target_include_directories(opentelemetry SYSTEM PUBLIC ${CMAKE_CURRENT_BINARY_DIR})
target_link_libraries (opentelemetry PUBLIC ch_contrib::grpc)
target_link_libraries (opentelemetry PRIVATE clickhouse_common_io)

# Ignore warnings while compiling protobuf-generated *.pb.h and *.pb.cpp files.
target_compile_options(opentelemetry PRIVATE "-w")
# Disable clang-tidy for protobuf-generated *.pb.h and *.pb.cpp files.
set_target_properties(opentelemetry PROPERTIES CXX_CLANG_TIDY "")
