
file(GLOB_RECURSE PROTO_FILES *.proto)

PROTOBUF_GENERATE_GRPC_CPP(dda_grpc_proto_sources dda_grpc_proto_headers ${PROTO_FILES})

# Ignore warnings while compiling protobuf-generated *.pb.h and *.pb.cpp files.
set (CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -w")

# Disable clang-tidy for protobuf-generated *.pb.h and *.pb.cpp files.
set (CMAKE_CXX_CLANG_TIDY "")

add_library(dda_grpc_protos ${dda_grpc_proto_headers} ${dda_grpc_proto_sources})
target_include_directories(dda_grpc_protos SYSTEM PUBLIC ${CMAKE_CURRENT_BINARY_DIR})
target_link_libraries (dda_grpc_protos PUBLIC ch_contrib::grpc)
