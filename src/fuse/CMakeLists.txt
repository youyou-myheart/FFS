add_library(ffs_fuse STATIC
    ffs_fuse.cpp
)
target_include_directories(ffs_fuse PUBLIC
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_fuse PUBLIC
    ffs_common
    ffs_backend
    ffs_data
    ffs_meta
    ffs_client
    ffs_worker
    Threads::Threads
)

if(FFS_ENABLE_FUSE)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(FUSE3 REQUIRED IMPORTED_TARGET fuse3)
    target_compile_definitions(ffs_fuse PUBLIC FFS_ENABLE_FUSE=1)
    target_link_libraries(ffs_fuse PUBLIC PkgConfig::FUSE3)
endif()
