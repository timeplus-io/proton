if (TARGET ch_contrib::grpc)
    add_subdirectory (dda_grpc_protos)

    if (ENABLE_TESTS)
        add_subdirectory(tests)
    endif ()
endif()
