cmake_minimum_required(VERSION 3.16)
project(zec_direct LANGUAGES CXX VERSION 0.1.0)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT DEFINED CMAKE_CXX_EXTENSIONS)
  set(CMAKE_CXX_EXTENSIONS OFF)
endif()
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Debug)
endif()

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  set(ZC_IS_TOP_LEVEL ON)
else()
  set(ZC_IS_TOP_LEVEL OFF)
endif()

set(ZC_SANITIZE "none" CACHE STRING "Sanitizer for tests and examples: none | address | thread")
set_property(CACHE ZC_SANITIZE PROPERTY STRINGS none address thread)
option(ZC_BUILD_TESTS "Build the tests" ${ZC_IS_TOP_LEVEL})
option(ZC_BUILD_EXAMPLES "Build the examples" ${ZC_IS_TOP_LEVEL})
option(ZC_BUILD_BENCH "Build the benchmarks" OFF)

find_package(Threads REQUIRED)

# The library itself: header only, C++17, Linux (memfd, futex, pidfd, SCM_RIGHTS).
add_library(zc_direct INTERFACE)
add_library(zc::direct ALIAS zc_direct)
target_include_directories(zc_direct INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>)
target_compile_features(zc_direct INTERFACE cxx_std_17)
target_link_libraries(zc_direct INTERFACE Threads::Threads)

# zc::idl: what the code zidl generates is built from (include/zc/idl); it uses zc::direct as any application
# does. cmake/zidl.cmake finds or builds Lua 5.4 for zidl and defines zc_idl_generate().
add_library(zc_idl INTERFACE)
add_library(zc::idl ALIAS zc_idl)
target_link_libraries(zc_idl INTERFACE zc_direct)
include(cmake/zidl.cmake)

# Warnings and sanitizers for this repository's own code; consumers are not forced to use them.
add_library(zc_dev_options INTERFACE)
target_compile_options(zc_dev_options INTERFACE -Wall -Wextra -Wpedantic -Wshadow -Wconversion)
if(ZC_SANITIZE STREQUAL "address")
  target_compile_options(zc_dev_options INTERFACE -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(zc_dev_options INTERFACE -fsanitize=address,undefined)
elseif(ZC_SANITIZE STREQUAL "thread")
  target_compile_options(zc_dev_options INTERFACE -fsanitize=thread -fno-omit-frame-pointer)
  target_link_options(zc_dev_options INTERFACE -fsanitize=thread)
endif()

find_library(ZC_RT_LIBRARY rt)  # shm_open on older C libraries

enable_testing()

if(ZC_BUILD_TESTS)
  add_executable(zc_tests
    tests/test_main.cpp
    tests/direct/memory/test_layout.cpp
    tests/direct/common/test_intrusive_list.cpp
    tests/direct/communication/test_ring.cpp
    tests/direct/communication/test_ledger.cpp
    tests/direct/communication/test_publisher.cpp
    tests/direct/communication/test_latest.cpp
    tests/direct/control/test_membership.cpp
    tests/direct/control/test_lifecycle.cpp
    tests/direct/posix/test_posix.cpp
  )
  target_link_libraries(zc_tests PRIVATE zc_direct zc_dev_options)
  target_include_directories(zc_tests PRIVATE tests)
  if(ZC_RT_LIBRARY)
    target_link_libraries(zc_tests PRIVATE ${ZC_RT_LIBRARY})
  endif()
  add_test(NAME zc_tests COMMAND zc_tests)

  # IDL: zidl's own tests, and zc::idl with the code zidl generates from tests/idl/spec.
  if(ZC_IDL_AVAILABLE)
    add_test(NAME zidl_tests COMMAND ${ZC_LUA_COMMAND} ${ZC_ZIDL_DIR}/test_zidl.lua
             WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
    zc_idl_generate(zc_idl_test_features ROOT tests/idl/spec DEPLOYMENT features)
    add_executable(zc_idl_tests tests/test_main.cpp tests/idl/test_idl.cpp)
    target_link_libraries(zc_idl_tests PRIVATE zc_idl_test_features zc_dev_options)
    target_include_directories(zc_idl_tests PRIVATE tests)
    if(ZC_RT_LIBRARY)
      target_link_libraries(zc_idl_tests PRIVATE ${ZC_RT_LIBRARY})
    endif()
    add_test(NAME zc_idl_tests COMMAND zc_idl_tests)
    set_tests_properties(zc_idl_tests PROPERTIES TIMEOUT 60)
  endif()

  # The isolation rule is a compile-time check: an overcommitted configuration must be refused.
  add_executable(zc_overcommit_refused EXCLUDE_FROM_ALL tests/compile_fail/overcommitted.cpp)
  target_link_libraries(zc_overcommit_refused PRIVATE zc_direct)
  add_test(NAME zc_overcommit_refused
           COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR} --target zc_overcommit_refused)
  set_tests_properties(zc_overcommit_refused PROPERTIES PASS_REGULAR_EXPRESSION "publisher without a buffer")
endif()

if(ZC_BUILD_EXAMPLES)
  add_executable(thread_direct_pubsub examples/thread_pubsub.cpp)
  target_link_libraries(thread_direct_pubsub PRIVATE zc_direct zc_dev_options)
  add_test(NAME thread_direct_pubsub COMMAND thread_direct_pubsub)

  add_executable(ipc_direct_pubsub examples/process_pubsub.cpp)
  target_link_libraries(ipc_direct_pubsub PRIVATE zc_direct zc_dev_options)
  if(ZC_RT_LIBRARY)
    target_link_libraries(ipc_direct_pubsub PRIVATE ${ZC_RT_LIBRARY})
  endif()
  add_test(NAME ipc_direct_pubsub COMMAND ipc_direct_pubsub)

  # One minimal program per use case of the documentation (zec_docs); each checks its own outcome.
  set(ZC_MVPS threads wait_for processes latest addressed slow_subscriber crash_recovery publisher_restart
              sealed_publishing access_control custom_rendezvous)
  foreach(mvp IN LISTS ZC_MVPS)
    add_executable(mvp_${mvp} examples/mvp/${mvp}.cpp)
    target_link_libraries(mvp_${mvp} PRIVATE zc_direct zc_dev_options)
    if(ZC_RT_LIBRARY)
      target_link_libraries(mvp_${mvp} PRIVATE ${ZC_RT_LIBRARY})
    endif()
    add_test(NAME mvp_${mvp} COMMAND mvp_${mvp})
    set_tests_properties(mvp_${mvp} PROPERTIES TIMEOUT 60)
  endforeach()

  if(ZC_IDL_AVAILABLE)
    # The use cases of the IDL layer: a program built for a deployment of examples/mvp/idl, and its test.
    function(zc_idl_mvp target program deployment)
      zc_idl_generate(${target}_idl ROOT examples/mvp/idl DEPLOYMENT ${deployment})
      add_executable(${target} examples/mvp/${program}.cpp)
      target_link_libraries(${target} PRIVATE ${target}_idl zc_dev_options)
      if(ZC_RT_LIBRARY)
        target_link_libraries(${target} PRIVATE ${ZC_RT_LIBRARY})
      endif()
      add_test(NAME ${target} COMMAND ${target})
      set_tests_properties(${target} PROPERTIES TIMEOUT 60)
    endfunction()
    foreach(mvp IN ITEMS typed variable_size mixed_integrity partial_snapshot history checks slot_table)
      zc_idl_mvp(mvp_${mvp} ${mvp} ${mvp})
    endforeach()
    # One program for every deployment: deployments.cpp, built for base and for premium.
    foreach(deployment IN ITEMS base premium)
      zc_idl_mvp(mvp_deployments_${deployment} deployments ${deployment})
    endforeach()

    # The example of the IDL layer (examples/idl): a lidar driver and a ground filter, a program each, built for
    # deployment two_apps; the test runs both, side by side with other runs.
    zc_idl_generate(idl_two_apps ROOT examples/idl DEPLOYMENT two_apps)
    foreach(app IN ITEMS lidar_driver ground_filter)
      add_executable(${app} examples/idl/apps/${app}/${app}.cpp)
      target_link_libraries(${app} PRIVATE idl_two_apps zc_dev_options)
      if(ZC_RT_LIBRARY)
        target_link_libraries(${app} PRIVATE ${ZC_RT_LIBRARY})
      endif()
    endforeach()
    add_test(NAME idl_two_apps
             COMMAND sh -c "p=/t$$; \"$1\" --prefix $p --same-user --period-ms 20 & d=$!; \
\"$2\" --prefix $p --same-user --scans 5; r=$?; kill $d; wait $d 2>/dev/null; exit $r"
                     sh $<TARGET_FILE:lidar_driver> $<TARGET_FILE:ground_filter>)
    set_tests_properties(idl_two_apps PROPERTIES TIMEOUT 60)

    # The same driver for deployment l2, where it also publishes its status: one app, many deployments.
    zc_idl_generate(idl_l2 ROOT examples/idl DEPLOYMENT l2)
    add_executable(lidar_driver_l2 examples/idl/apps/lidar_driver/lidar_driver.cpp)
    target_link_libraries(lidar_driver_l2 PRIVATE idl_l2 zc_dev_options)
  endif()
endif()

# Benchmarks. See bench/run_bench_ipc.py and bench/run_pingpong_vs_*.sh.
if(ZC_BUILD_BENCH)
  # Cross-process: streaming and ping-pong over a TopicServer / TopicClient.
  add_executable(bench_ipc bench/bench_ipc.cpp)
  target_link_libraries(bench_ipc PRIVATE zc_direct)
  if(ZC_RT_LIBRARY)
    target_link_libraries(bench_ipc PRIVATE ${ZC_RT_LIBRARY})
  endif()

  # In-process: cost per sample, and what a slow subscriber gets in queue and latest delivery.
  add_executable(bench_direct bench/bench_direct.cpp)
  target_link_libraries(bench_direct PRIVATE zc_direct zc_dev_options)

  # The hardware floor of request/response: one cache line between two pinned threads.
  add_executable(bench_floor bench/bench_floor.cpp)
  target_link_libraries(bench_floor PRIVATE zc_dev_options Threads::Threads)
endif()
