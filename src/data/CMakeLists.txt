add_library(ffs_data STATIC
    pfl_layout.cpp
    extent_map.cpp
)
target_include_directories(ffs_data PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_data PUBLIC ffs_common)
