add_executable(ffs_bench ffs_bench.cpp)
target_include_directories(ffs_bench PRIVATE ${CMAKE_SOURCE_DIR}/src)
target_link_libraries(ffs_bench PRIVATE
    ffs_usrbio
    ffs_client
    ffs_cache
    ffs_meta
    ffs_backend
    ffs_data
    ffs_common
    Threads::Threads
)
