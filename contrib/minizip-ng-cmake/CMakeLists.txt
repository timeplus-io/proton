set(MINIZIP_SOURCE_DIR "${proton_SOURCE_DIR}/contrib/minizip-ng")

if(NOT EXISTS "${MINIZIP_SOURCE_DIR}/CMakeLists.txt")
    message(FATAL_ERROR "Submodule minizip-ng is missing. Run\n    git submodule update --init")
endif()

# Configure minizip-ng with minimal features for zip creation
# We only need basic zip functionality with zlib compression
set(MZ_COMPAT ON)
set(MZ_ZLIB ON)
set(MZ_ZLIB_FLAVOR "zlib")
set(MZ_BZIP2 OFF)
set(MZ_LZMA OFF)
set(MZ_PPMD OFF)
set(MZ_ZSTD OFF)
set(MZ_OPENSSL OFF)
set(MZ_WZAES OFF)
set(MZ_PKCRYPT OFF)
set(MZ_ICU OFF)
set(MZ_ICONV OFF)
set(MZ_LIBBSD OFF)
set(MZ_LIBCOMP OFF)
set(MZ_FILE32_API OFF)
set(MZ_COMPRESS_ONLY OFF)
set(MZ_DECOMPRESS_ONLY OFF)
set(MZ_BUILD_TESTS OFF)
set(MZ_BUILD_UNIT_TESTS OFF)
set(MZ_BUILD_FUZZ_TESTS OFF)
set(MZ_CODE_COVERAGE OFF)
set(MZ_FETCH_LIBS OFF)

# Add subdirectory to build minizip-ng
add_subdirectory(${MINIZIP_SOURCE_DIR} ${CMAKE_CURRENT_BINARY_DIR}/minizip-ng-build)

# Create alias library
add_library(ch_contrib::minizip ALIAS minizip)
