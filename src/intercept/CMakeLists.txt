set_target_properties(ffs_common ffs_backend ffs_cache ffs_data ffs_meta ffs_client ffs_usrbio
    PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_library(ffs_intercept SHARED
    ffs_intercept.cpp
)
target_include_directories(ffs_intercept PRIVATE
    ${CMAKE_SOURCE_DIR}/src
)
target_link_libraries(ffs_intercept PRIVATE
    ffs_usrbio
    ${CMAKE_DL_LIBS}
    Threads::Threads
)
