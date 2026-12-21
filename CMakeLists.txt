cmake_minimum_required(VERSION 3.20)
project(ffs VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")

option(FFS_ENABLE_PROTOBUF "Compile protobuf schemas under proto/" OFF)
option(FFS_ENABLE_FSTORE "Enable native FStore C++20 SDK backend" OFF)
option(FFS_ENABLE_FUSE "Build FUSE3 mount frontend (Linux)" OFF)
option(FFS_ENABLE_USRBIO "Build USRBIO shared-memory zero-copy channel" OFF)
option(FFS_ENABLE_MPI "Build MPI-IO ROMIO ADIO driver" OFF)

find_package(Threads REQUIRED)

if(FFS_ENABLE_PROTOBUF)
    find_package(Protobuf REQUIRED)
    add_subdirectory(proto)
endif()

add_subdirectory(src/common)
add_subdirectory(src/backend)
add_subdirectory(src/data)
add_subdirectory(src/meta)
add_subdirectory(src/client)
add_subdirectory(src/cli)

include(CTest)
if(BUILD_TESTING)
    add_subdirectory(tests)
endif()
add_subdirectory(benchmarks)
