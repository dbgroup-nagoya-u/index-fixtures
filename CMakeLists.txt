cmake_minimum_required(VERSION "3.11")

# decline in-source build
if("${CMAKE_SOURCE_DIR}" STREQUAL "${CMAKE_BINARY_DIR}")
  message(FATAL_ERROR "In-source builds are not allowed.")
endif()

# project information
project(
  index_fixtures
  VERSION "0.5.0"
  DESCRIPTION "An open-source index fixture classes."
  LANGUAGES "CXX"
)

if(NOT TARGET dbgroup::${PROJECT_NAME})
  # enable features
  include(FetchContent)

  #----------------------------------------------------------------------------#
  # Build options
  #----------------------------------------------------------------------------#

  option(
    DBGROUP_TEST_DISABLE_RECORD_MERGING
    "Disable delta-update related tests."
    ON
  )

  option(
    DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST
    "Disable scan-verification related tests."
    ON
  )

  set(
    DBGROUP_TEST_THREAD_NUM
    "2" CACHE STRING
    "The maximum number of threads unit testing."
  )

  set(
    DBGROUP_TEST_RANDOM_SEED
    "0" CACHE STRING
    "A fixed seed value to reproduce unit tests."
  )

  set(
    DBGROUP_TEST_EXEC_NUM
    "1E5" CACHE STRING
    "The number of executions per a thread."
  )

  set(
    DBGROUP_TEST_PAGE_SIZE
    "0" CACHE STRING
    "The page size for indexes that can set it (0 for their default values)."
  )

  set(
    DBGROUP_TEST_MAX_VARLEN_KEY_SIZE
    "32" CACHE STRING
    "The expected maximum size of a variable-length key."
  )

  set(
    DBGROUP_TEST_MAX_VARLEN_PAYLOAD_SIZE
    "32" CACHE STRING
    "The expected maximum size of a variable-length payload."
  )

  option(
    DBGROUP_TEST_OVERRIDE_MIMALLOC
    "Override entire memory allocation with mimalloc."
    OFF
  )

  set(
    DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_NUM
    "1" CACHE STRING
    "The number of servers in a cluster (for distributed indexes)."
  )

  set(
    DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_ID
    "0" CACHE STRING
    "The ID of this server in a cluster (for distributed indexes)."
  )

  #----------------------------------------------------------------------------#
  # Configurations: external libraries
  #----------------------------------------------------------------------------#

  # use multi-threads
  find_package(Threads)

  # use GTest
  find_package(GTest CONFIG QUIET)
  if(GTest_FOUND)
    message(STATUS "[${PROJECT_NAME}] GTest found: ver. ${GTest_VERSION}")
  else()
    message(STATUS "[${PROJECT_NAME}] GTest not found: fetching from GitHub")
    FetchContent_Declare(
      googletest
      GIT_REPOSITORY "https://github.com/google/googletest"
      GIT_TAG "063de7e9578f82b369302001269680b4b1553359" # v1.18.0
    )
    FetchContent_MakeAvailable(googletest)

    # googletest sets its version only in its own scope, so read it from its CMakeLists.txt
    file(STRINGS "${googletest_SOURCE_DIR}/CMakeLists.txt" DBGROUP_GTEST_VERSION
      REGEX "^set\\(GOOGLETEST_VERSION [0-9.]+\\)$"
    )
    string(REGEX MATCH "[0-9.]+" DBGROUP_GTEST_VERSION "${DBGROUP_GTEST_VERSION}")
    message(STATUS "[${PROJECT_NAME}] GTest fetched: ver. ${DBGROUP_GTEST_VERSION}")
  endif()

  if(${DBGROUP_TEST_OVERRIDE_MIMALLOC})
    message(STATUS "[${PROJECT_NAME}] override malloc/free using mimalloc.")
    find_package(mimalloc CONFIG QUIET)
    if(mimalloc_FOUND)
      message(STATUS "[${PROJECT_NAME}] mimalloc found: ver. ${mimalloc_VERSION}")
    else()
      message(STATUS "[${PROJECT_NAME}] mimalloc not found: fetching from GitHub")
      set(MI_BUILD_SHARED OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
      set(MI_BUILD_OBJECT OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
      set(MI_BUILD_TESTS OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
      FetchContent_Declare(
        mimalloc
        GIT_REPOSITORY "https://github.com/microsoft/mimalloc"
        GIT_TAG "1c842769cd1ef35f044f659804806505b58f0b48" # v3.7.1
      )
      FetchContent_MakeAvailable(mimalloc)

      # mimalloc sets its version only in its own scope, so read it in a function scope
      function(dbgroup_get_mimalloc_version OUT_VAR)
        include("${mimalloc_SOURCE_DIR}/cmake/mimalloc-config-version.cmake")
        set(${OUT_VAR} "${mi_version}" PARENT_SCOPE)
      endfunction()
      dbgroup_get_mimalloc_version(DBGROUP_MIMALLOC_VERSION)
      message(STATUS "[${PROJECT_NAME}] mimalloc fetched: ver. ${DBGROUP_MIMALLOC_VERSION}")
    endif()
  endif()

  #----------------------------------------------------------------------------#
  # Configurations: our libraries
  #----------------------------------------------------------------------------#

  # use our utility library
  FetchContent_Declare(
    cpp-utility
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-utility"
    GIT_TAG "6988e6ffd8069dc3ab9c2fd1e917646aefe2e454" # v0.21.1
  )
  FetchContent_MakeAvailable(cpp-utility)

  #----------------------------------------------------------------------------#
  # Build targets
  #----------------------------------------------------------------------------#

  add_library(${PROJECT_NAME} INTERFACE)
  add_library(dbgroup::${PROJECT_NAME} ALIAS ${PROJECT_NAME})
  target_compile_features(${PROJECT_NAME} INTERFACE
    "cxx_std_20"
  )
  target_compile_definitions(${PROJECT_NAME} INTERFACE
    $<$<BOOL:${DBGROUP_TEST_DISABLE_RECORD_MERGING}>:DBGROUP_TEST_DISABLE_RECORD_MERGING>
    $<$<BOOL:${DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST}>:DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST>
    DBGROUP_TEST_THREAD_NUM=${DBGROUP_TEST_THREAD_NUM}
    DBGROUP_TEST_RANDOM_SEED=${DBGROUP_TEST_RANDOM_SEED}
    DBGROUP_TEST_EXEC_NUM=${DBGROUP_TEST_EXEC_NUM}
    DBGROUP_TEST_PAGE_SIZE=${DBGROUP_TEST_PAGE_SIZE}
    DBGROUP_TEST_MAX_VARLEN_KEY_SIZE=${DBGROUP_TEST_MAX_VARLEN_KEY_SIZE}
    DBGROUP_TEST_MAX_VARLEN_PAYLOAD_SIZE=${DBGROUP_TEST_MAX_VARLEN_PAYLOAD_SIZE}
    DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_NUM=${DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_NUM}
    DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_ID=${DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_ID}
  )
  target_include_directories(${PROJECT_NAME} INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
  )
  target_link_libraries(${PROJECT_NAME} INTERFACE
    Threads::Threads
    dbgroup::cpp_utility
    GTest::gtest_main
    $<$<BOOL:${DBGROUP_TEST_OVERRIDE_MIMALLOC}>:mimalloc-static>
  )

  #----------------------------------------------------------------------------#
  # Build unit tests
  #----------------------------------------------------------------------------#

  option(DBGROUP_INDEX_FIXTURES_BUILD_TESTS "Build unit tests" OFF)
  if(${DBGROUP_INDEX_FIXTURES_BUILD_TESTS})
    enable_testing()
    add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/test")
  endif()
endif()
