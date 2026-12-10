if (TARGET ch_contrib::grpc)
    add_subdirectory (grpc_protos)
    # proton: starts
    add_subdirectory (OpenTelemetry)
    # proton: ends
endif()

