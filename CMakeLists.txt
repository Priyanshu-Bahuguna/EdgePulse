cmake_minimum_required(VERSION 3.16)

project(EdgePulse
  VERSION 0.1.0
  LANGUAGES CXX
)

# Strict ISO C++17 (no GNU extensions)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(Threads REQUIRED)

# Mutually exclusive sanitizer selector (applied globally BEFORE FetchContent deps
# so GoogleTest and EdgePulse share identical sanitizer ABI and shadow memory).
set(EDGEPULSE_SANITIZER "NONE" CACHE STRING "Sanitizer configuration: NONE, ASAN_UBSAN, TSAN")
set_property(CACHE EDGEPULSE_SANITIZER PROPERTY STRINGS NONE ASAN_UBSAN TSAN)
string(TOUPPER "${EDGEPULSE_SANITIZER}" EDGEPULSE_SANITIZER_UPPER)

if(EDGEPULSE_SANITIZER_UPPER STREQUAL "NONE")
  message(STATUS "EdgePulse sanitizer mode: NONE")
elseif(EDGEPULSE_SANITIZER_UPPER STREQUAL "ASAN_UBSAN")
  message(STATUS "EdgePulse sanitizer mode: ASAN_UBSAN")
  add_compile_options(
    -fsanitize=address,undefined
    -fno-omit-frame-pointer
    -fno-sanitize-recover=all
  )
  add_link_options(-fsanitize=address,undefined)
elseif(EDGEPULSE_SANITIZER_UPPER STREQUAL "TSAN")
  message(STATUS "EdgePulse sanitizer mode: TSAN")
  add_compile_options(
    -fsanitize=thread
    -fno-omit-frame-pointer
  )
  add_link_options(-fsanitize=thread)
else()
  message(FATAL_ERROR
    "Invalid EDGEPULSE_SANITIZER='${EDGEPULSE_SANITIZER}'. Use NONE, ASAN_UBSAN, or TSAN."
  )
endif()

# Scoped strict compiler warnings (applied ONLY to EdgePulse targets, never 3rd-party deps)
add_library(edgepulse_options INTERFACE)
target_compile_options(edgepulse_options INTERFACE
  -Wall
  -Wextra
  -Werror
  -Wpedantic
  -Wshadow
  -Wconversion
  -Wsign-conversion
  -Wnon-virtual-dtor
)
target_link_libraries(edgepulse_options INTERFACE Threads::Threads)

# Link librt for shm_open/shm_unlink on older glibc (< 2.34)
if(UNIX AND NOT APPLE)
  find_library(RT_LIBRARY rt)
endif()

# Core static library shared by executables, tests, and benchmarks
add_library(edgepulse_lib STATIC
  src/protocol/crc32.cpp
  src/ipc/unix_socket_transport.cpp
  src/ipc/shm_ring_transport.cpp
)
target_include_directories(edgepulse_lib
  PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(edgepulse_lib
  PUBLIC
    edgepulse_options
)
if(RT_LIBRARY)
  target_link_libraries(edgepulse_lib PUBLIC ${RT_LIBRARY})
endif()

# Executables
add_executable(edge_daemon src/daemon/main.cpp)
target_link_libraries(edge_daemon PRIVATE edgepulse_lib)

add_executable(sensor_sim src/simulator/main.cpp)
target_link_libraries(sensor_sim PRIVATE edgepulse_lib)

# Tests (GoogleTest fetched via FetchContent)
option(EDGEPULSE_BUILD_TESTS "Build EdgePulse unit and integration tests" ON)
if(EDGEPULSE_BUILD_TESTS)
  include(FetchContent)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)

  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.15.2
    GIT_SHALLOW    TRUE
  )
  FetchContent_MakeAvailable(googletest)

  enable_testing()
  include(GoogleTest)
  add_subdirectory(tests)
endif()

# Benchmarks
option(EDGEPULSE_BUILD_BENCHMARKS "Build EdgePulse benchmark suite" ON)
if(EDGEPULSE_BUILD_BENCHMARKS)
  add_subdirectory(benchmarks)
endif()
