cmake_minimum_required(VERSION 3.14) # gtest requires a newer version
project(KVStore)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# --- Main Program ---
add_executable(kvstore main.cpp kvstore.cpp)

find_package(Threads REQUIRED)
target_link_libraries(kvstore PRIVATE Threads::Threads)


# --- Google Test Setup (Automatically downloads and prepares gtest) ---
include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip
)
# For Windows:
# GIT_REPOSITORY https://github.com/google/googletest.git
# GIT_TAG release-1.14.0

FetchContent_MakeAvailable(googletest)


# --- Test Program ---
# This creates a separate program for running our tests
add_executable(kvstore_tests tests.cpp kvstore.cpp)

# This links our test program with the gtest libraries
target_link_libraries(kvstore_tests PRIVATE gtest_main)