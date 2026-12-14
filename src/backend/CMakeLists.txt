add_library(ffs_backend STATIC
    memory_backend.cpp
    fstore/fstore_backend.cpp
)
target_include_directories(ffs_backend PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_backend PUBLIC ffs_common)

if(FFS_ENABLE_FSTORE)
    target_compile_definitions(ffs_backend PUBLIC FFS_ENABLE_FSTORE=1)
endif()
