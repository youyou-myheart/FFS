protobuf_generate_cpp(FFS_PROTO_SRCS FFS_PROTO_HDRS
    ffs_meta.proto
    ffs_usrbio.proto
)

add_library(ffs_proto STATIC ${FFS_PROTO_SRCS} ${FFS_PROTO_HDRS})
target_include_directories(ffs_proto PUBLIC
    ${CMAKE_CURRENT_BINARY_DIR}
    ${Protobuf_INCLUDE_DIRS}
)
target_link_libraries(ffs_proto PUBLIC ${Protobuf_LIBRARIES})
