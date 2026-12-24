add_library(ffs_cache STATIC
    block_cache.cpp
)
target_include_directories(ffs_cache PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_cache PUBLIC
    ffs_common
    Threads::Threads
)
