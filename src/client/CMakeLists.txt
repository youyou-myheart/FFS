add_library(ffs_client STATIC
    file_data_engine.cpp
)
target_include_directories(ffs_client PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_client PUBLIC
    ffs_meta
    ffs_data
    ffs_cache
    ffs_backend
    ffs_common
)
