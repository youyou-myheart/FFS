add_library(ffs_common STATIC
    buffer_pool.cpp
)
target_include_directories(ffs_common PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_common PUBLIC Threads::Threads)
