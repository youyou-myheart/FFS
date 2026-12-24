add_library(ffs_backend STATIC
    memory_backend.cpp
    fstore/fstore_backend.cpp
)
target_include_directories(ffs_backend PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_backend PUBLIC ffs_common)

if(FFS_ENABLE_FSTORE)
    if(NOT FSTORE_SOURCE_DIR OR NOT FSTORE_BUILD_DIR)
        message(FATAL_ERROR
            "FFS_ENABLE_FSTORE=ON requires -DFSTORE_SOURCE_DIR=<path> and -DFSTORE_BUILD_DIR=<path>")
    endif()
    find_package(Protobuf REQUIRED)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(BRPC REQUIRED IMPORTED_TARGET brpc)

    target_compile_definitions(ffs_backend PUBLIC FFS_ENABLE_FSTORE=1)
    target_include_directories(ffs_backend PRIVATE
        "${FSTORE_SOURCE_DIR}/src"
        "${FSTORE_BUILD_DIR}/proto"
    )
    target_link_libraries(ffs_backend PUBLIC
        "${FSTORE_BUILD_DIR}/src/sdk/libspace_client.a"
        "${FSTORE_BUILD_DIR}/src/sdk/libfmeta_client.a"
        "${FSTORE_BUILD_DIR}/src/sdk/libfmaster_client.a"
        "${FSTORE_BUILD_DIR}/src/sdk/libchunk_client.a"
        "${FSTORE_BUILD_DIR}/proto/libfmeta_rpc.a"
        "${FSTORE_BUILD_DIR}/proto/libfmaster_rpc.a"
        "${FSTORE_BUILD_DIR}/proto/libchunk_rpc.a"
        "${FSTORE_BUILD_DIR}/src/common/libfstore_erasure.a"
        protobuf::libprotobuf
        PkgConfig::BRPC
        Threads::Threads
    )
endif()
