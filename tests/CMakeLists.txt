add_executable(test_encoding_and_buffer common/test_encoding_and_buffer.cpp)
target_include_directories(test_encoding_and_buffer PRIVATE ${CMAKE_SOURCE_DIR}/src ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(test_encoding_and_buffer PRIVATE ffs_common)
add_test(NAME test_encoding_and_buffer COMMAND test_encoding_and_buffer)

add_executable(test_pfl_and_extent data/test_pfl_and_extent.cpp)
target_include_directories(test_pfl_and_extent PRIVATE ${CMAKE_SOURCE_DIR}/src ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(test_pfl_and_extent PRIVATE ffs_data ffs_common)
add_test(NAME test_pfl_and_extent COMMAND test_pfl_and_extent)

add_executable(test_meta_engine meta/test_meta_engine.cpp)
target_include_directories(test_meta_engine PRIVATE ${CMAKE_SOURCE_DIR}/src ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(test_meta_engine PRIVATE ffs_meta ffs_backend ffs_data ffs_common)
add_test(NAME test_meta_engine COMMAND test_meta_engine)
