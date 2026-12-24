add_executable(ffs
    ffs_cli.cpp
)
target_include_directories(ffs PRIVATE
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs PRIVATE
    ffs_common
    ffs_backend
    ffs_cache
    ffs_data
    ffs_meta
    ffs_client
    ffs_usrbio
    ffs_worker
    ffs_fuse
)
