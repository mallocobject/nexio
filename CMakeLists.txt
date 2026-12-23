cmake_minimum_required(VERSION 3.21)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR
   AND NOT DEFINED CMAKE_CXX_COMPILER
   AND NOT DEFINED CMAKE_TOOLCHAIN_FILE
   AND "$ENV{CMAKE_TOOLCHAIN_FILE}" STREQUAL ""
   AND "$ENV{CXX}" STREQUAL "")
    find_program(CMAKE_CXX_COMPILER NAMES g++-14 REQUIRED)
endif()

project(vexio LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)

add_library(vexio INTERFACE)
add_library(vexio::vexio ALIAS vexio)

target_compile_features(vexio INTERFACE cxx_std_23)
target_link_libraries(vexio INTERFACE Threads::Threads)

target_include_directories(vexio INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
)

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_options(vexio INTERFACE -fcoroutines)
endif()

add_subdirectory(test)
