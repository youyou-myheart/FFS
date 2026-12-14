add_library(ffs_meta STATIC
    meta_engine.cpp
)
target_include_directories(ffs_meta PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_meta PUBLIC
    ffs_common
    ffs_backend
    ffs_data
)
