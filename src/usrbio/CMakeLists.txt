add_library(ffs_usrbio STATIC
    usrbio_ring.cpp
)
target_include_directories(ffs_usrbio PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_usrbio PUBLIC
    ffs_common
    ffs_client
    Threads::Threads
)
