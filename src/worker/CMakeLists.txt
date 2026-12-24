add_library(ffs_worker STATIC
    maintenance_worker.cpp
)
target_include_directories(ffs_worker PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_worker PUBLIC
    ffs_common
    ffs_backend
    ffs_data
    ffs_meta
    ffs_client
    Threads::Threads
)
