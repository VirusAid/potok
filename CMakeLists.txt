cmake_minimum_required(VERSION 3.14)

project(potok
    VERSION 0.1.0
    DESCRIPTION "A C++20 coroutine runtime for structured concurrency"
    HOMEPAGE_URL "https://github.com/VirusAid/potok"
    LANGUAGES CXX)

# --- options --------------------------------------------------------------
option(POTOK_BUILD_TESTS    "Build the tests"    ON)
option(POTOK_BUILD_EXAMPLES "Build the examples" ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# --- library --------------------------------------------------------------
add_library(potok src/thread_pool.cpp)
add_library(potok::potok ALIAS potok)

target_include_directories(potok PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)

target_compile_features(potok PUBLIC cxx_std_20)
target_link_libraries(potok PUBLIC Threads::Threads)

# GCC before 11 needs an explicit coroutine flag.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU"
   AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 11.0)
    target_compile_options(potok PUBLIC -fcoroutines)
endif()

if(MSVC)
    target_compile_options(potok PRIVATE /W4)
else()
    target_compile_options(potok PRIVATE -Wall -Wextra -Wpedantic)
endif()

# --- tests ----------------------------------------------------------------
if(POTOK_BUILD_TESTS)
    enable_testing()
    add_executable(potok_tests tests/test_main.cpp)
    target_link_libraries(potok_tests PRIVATE potok)
    add_test(NAME potok_tests COMMAND potok_tests)
endif()

# --- examples -------------------------------------------------------------
if(POTOK_BUILD_EXAMPLES)
    add_executable(demo_pipeline examples/pipeline_demo.cpp)
    target_link_libraries(demo_pipeline PRIVATE potok)
endif()

# --- install --------------------------------------------------------------
include(GNUInstallDirs)
install(TARGETS potok
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
