# v2 next to the original: BufferLedgerV2, IndexRingV2, the Publisher with a history and a grant for each
# subscriber, latest delivery without a mailbox, and WaitSet. Tests and benchmarks. A project of its own, so
# that the main build stays as it is. From the root of the repository:
#
#   cmake -S tests/ledger_v2 -B build/ledger_v2 -G Ninja && cmake --build build/ledger_v2
#   ctest --test-dir build/ledger_v2 --output-on-failure
#   build/ledger_v2/bench_ledger
cmake_minimum_required(VERSION 3.16)
project(zc_ledger_v2 LANGUAGES CXX)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug)
endif()
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_EXTENSIONS OFF)
set(ZC_SANITIZE "none" CACHE STRING "Sanitizer for the tests: none | address | thread")

get_filename_component(ZC_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../.. ABSOLUTE)
find_package(Threads REQUIRED)
find_library(ZC_RT_LIBRARY rt)
enable_testing()

function(zc_target name)
  target_include_directories(${name} PRIVATE ${ZC_ROOT}/include ${ZC_ROOT}/tests)
  target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic -Wshadow -Wconversion)
  target_link_libraries(${name} PRIVATE Threads::Threads)
  if(ZC_RT_LIBRARY)
    target_link_libraries(${name} PRIVATE ${ZC_RT_LIBRARY})
  endif()
endfunction()

function(zc_test name)
  add_executable(${name} ${ZC_ROOT}/tests/test_main.cpp ${ARGN})
  zc_target(${name})
  if(ZC_SANITIZE STREQUAL "address")
    target_compile_options(${name} PRIVATE -fsanitize=address,undefined -fno-omit-frame-pointer)
    target_link_options(${name} PRIVATE -fsanitize=address,undefined)
  elseif(ZC_SANITIZE STREQUAL "thread")
    target_compile_options(${name} PRIVATE -fsanitize=thread -fno-omit-frame-pointer)
    target_link_options(${name} PRIVATE -fsanitize=thread)
  endif()
  add_test(NAME ${name} COMMAND ${name})
  set_tests_properties(${name} PROPERTIES TIMEOUT 60)
endfunction()

# The linked ring, then the ledger: on its own, and in step with BufferLedger.
zc_test(ledger_v2_tests
  ${ZC_ROOT}/tests/direct/common/test_index_ring_v2.cpp
  ${ZC_ROOT}/tests/direct/communication/test_ledger_v2.cpp)

# include_v2/ in front of include/ replaces the headers that have a v2; nothing else changes.
function(zc_v2 name)
  target_include_directories(${name} BEFORE PRIVATE ${ZC_ROOT}/include_v2)
endfunction()

# The library's own tests on v2. test_lifecycle_v2.cpp and test_layout_v2.cpp stand in for the two that name
# the mailbox; the others are the same files.
zc_test(library_tests_on_v2
  ${ZC_ROOT}/tests/direct/communication/test_publisher.cpp
  ${ZC_ROOT}/tests/direct/communication/test_latest.cpp
  ${ZC_ROOT}/tests/direct/control/test_membership.cpp
  ${ZC_ROOT}/tests/direct/control/test_lifecycle_v2.cpp
  ${ZC_ROOT}/tests/direct/memory/test_layout_v2.cpp
  ${ZC_ROOT}/tests/direct/posix/test_posix.cpp)
zc_v2(library_tests_on_v2)

# Latest delivery without a mailbox: offers and claims at full speed, between threads and between processes.
# And a rendezvous of one's own, which wires one object less.
zc_test(offer_claim_v2_tests ${ZC_ROOT}/tests/direct/communication/test_offer_claim_v2.cpp)
zc_v2(offer_claim_v2_tests)
add_executable(custom_rendezvous_v2 ${ZC_ROOT}/examples/mvp/custom_rendezvous_v2.cpp)
zc_target(custom_rendezvous_v2)
zc_v2(custom_rendezvous_v2)
add_test(NAME custom_rendezvous_v2 COMMAND custom_rendezvous_v2)
set_tests_properties(custom_rendezvous_v2 PROPERTIES TIMEOUT 60)

# A publisher that stops before a subscriber noticed that it was let in, on v1 and v2.
zc_test(stop_unnoticed_tests ${ZC_ROOT}/tests/direct/control/test_stop_unnoticed.cpp)
zc_test(stop_unnoticed_tests_on_v2 ${ZC_ROOT}/tests/direct/control/test_stop_unnoticed.cpp)
zc_v2(stop_unnoticed_tests_on_v2)

# A publisher process that is killed, and the numbers of samples, on v1 and v2.
foreach(name IN ITEMS publisher_killed_tests publisher_killed_tests_on_v2)
  zc_test(${name} ${ZC_ROOT}/tests/direct/control/test_publisher_killed.cpp)
endforeach()
foreach(name IN ITEMS sample_numbers_tests sample_numbers_tests_on_v2)
  zc_test(${name} ${ZC_ROOT}/tests/direct/communication/test_sample_numbers.cpp ${ZC_ROOT}/tests/idl/test_seq.cpp)
endforeach()
zc_v2(publisher_killed_tests_on_v2)
zc_v2(sample_numbers_tests_on_v2)

# Subscribers of one process that come and go in several threads, on v1 and v2.
zc_test(slot_reuse_tests ${ZC_ROOT}/tests/direct/control/test_slot_reuse.cpp)
zc_test(slot_reuse_tests_on_v2 ${ZC_ROOT}/tests/direct/control/test_slot_reuse.cpp)
zc_v2(slot_reuse_tests_on_v2)

# What v2 adds: a history without copies.
zc_test(history_v2_tests ${ZC_ROOT}/tests/direct/communication/test_history_v2.cpp)
zc_v2(history_v2_tests)

# And a grant for each subscriber (kGrants). The cases that must not compile, each with the message it must give;
# case 0 is correct and shows that the others fail for the right reason.
zc_test(grants_v2_tests ${ZC_ROOT}/tests/direct/communication/test_grants_v2.cpp)
zc_v2(grants_v2_tests)
set(ZC_GRANTS_MESSAGES
  "publisher without a buffer"
  "one number for each slot"
  "kGrant or kGrants, not both"
  "a grant of at least 1"
  "hold the whole history")
foreach(case RANGE 0 5)
  set(name grants_v2_refused_${case})
  add_executable(${name} EXCLUDE_FROM_ALL ${ZC_ROOT}/tests/compile_fail/grants_v2.cpp)
  zc_target(${name})
  zc_v2(${name})
  target_compile_definitions(${name} PRIVATE ZC_CASE=${case})
  add_test(NAME ${name} COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR} --target ${name})
  set_tests_properties(${name} PROPERTIES RUN_SERIAL TRUE) # they share the build directory
  if(case GREATER 0)
    math(EXPR index "${case} - 1")
    list(GET ZC_GRANTS_MESSAGES ${index} message)
    set_tests_properties(${name} PROPERTIES PASS_REGULAR_EXPRESSION "${message}")
  endif()
endforeach()

# Sleeping on several subscribers at once: on v2, on v1, and without futex_waitv. All that it needs from the
# Subscriber is to be its friend. include_v2/'s Subscriber does not fit v1 (it has no mailbox), so v1 gets a copy
# of its own Subscriber with that one line, and the files it needs are put in front of include/.
set(ZC_WAIT_SET_ON_V1 ${CMAKE_CURRENT_BINARY_DIR}/wait_set_on_v1)
foreach(file IN ITEMS communication/wait_set.hpp posix/futex_waitv.hpp)
  configure_file(${ZC_ROOT}/include_v2/zc/direct/${file} ${ZC_WAIT_SET_ON_V1}/zc/direct/${file} COPYONLY)
endforeach()
set(ZC_V1_SUBSCRIBER ${ZC_ROOT}/include/zc/direct/communication/subscriber.hpp)
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${ZC_V1_SUBSCRIBER})
file(READ ${ZC_V1_SUBSCRIBER} original)
string(REPLACE "template <class Cfg> class Subscriber {" "template <unsigned kMax> class WaitSet;\n\n\
template <class Cfg> class Subscriber {\n  template <unsigned kMax> friend class WaitSet;\n" befriended "${original}")
if(befriended STREQUAL original)
  message(FATAL_ERROR "no place for the friend of WaitSet in ${ZC_V1_SUBSCRIBER}")
endif()
file(GENERATE OUTPUT ${ZC_WAIT_SET_ON_V1}/zc/direct/communication/subscriber.hpp CONTENT "${befriended}")
foreach(name IN ITEMS wait_set_tests wait_set_tests_on_v1 wait_set_tests_without_futex_waitv)
  zc_test(${name} ${ZC_ROOT}/tests/direct/communication/test_wait_set.cpp)
endforeach()
zc_v2(wait_set_tests)
zc_v2(wait_set_tests_without_futex_waitv)
target_include_directories(wait_set_tests_on_v1 BEFORE PRIVATE ${ZC_WAIT_SET_ON_V1})
target_compile_definitions(wait_set_tests_without_futex_waitv PRIVATE ZC_NO_FUTEX_WAITV)

# Pointers inside a sample (include/zc/idl/offset_ptr.hpp): the tests, the example with two processes, and a
# type that must be refused.
zc_test(offset_ptr_tests ${ZC_ROOT}/tests/idl/test_offset_ptr.cpp)
zc_test(offset_ptr_tests_on_v2 ${ZC_ROOT}/tests/idl/test_offset_ptr.cpp)
zc_v2(offset_ptr_tests_on_v2)
add_executable(offset_ptr_example ${ZC_ROOT}/examples/offset_ptr.cpp)
zc_target(offset_ptr_example)
add_test(NAME offset_ptr_example COMMAND offset_ptr_example)
set_tests_properties(offset_ptr_example PROPERTIES TIMEOUT 60)
add_executable(offset_ptr_vector_refused EXCLUDE_FROM_ALL ${ZC_ROOT}/tests/compile_fail/offset_ptr_vector.cpp)
zc_target(offset_ptr_vector_refused)
add_test(NAME offset_ptr_vector_refused
         COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR} --target offset_ptr_vector_refused)
set_tests_properties(offset_ptr_vector_refused PROPERTIES PASS_REGULAR_EXPRESSION "their data is not in the sample")

# Benchmarks, always optimised: the ledgers alone, then the library's benchmarks on each of them.
# bench/run_ledgers_vs_iceoryx2.py runs them side by side with iceoryx2.
function(zc_bench name source)
  add_executable(${name} ${ZC_ROOT}/${source})
  zc_target(${name})
  target_compile_options(${name} PRIVATE -O2 -DNDEBUG)
endfunction()

zc_bench(bench_ledger bench/bench_ledger.cpp)
zc_bench(bench_floor bench/bench_floor.cpp)
foreach(ledger IN ITEMS v1 v2)
  zc_bench(bench_direct_${ledger} bench/bench_direct.cpp)
  zc_bench(bench_ipc_${ledger} bench/bench_ipc.cpp)
  zc_bench(bench_threads_${ledger} bench/bench_threads.cpp)
  zc_bench(zc_cost_${ledger} analysis/iceoryx2/zc_cost.cpp)
  target_compile_definitions(bench_threads_${ledger} PRIVATE ZC_LEDGER_NAME="${ledger}")
  zc_bench(bench_two_processes_${ledger} bench/bench_two_processes.cpp)
  target_compile_definitions(bench_two_processes_${ledger} PRIVATE ZC_NAME="zc_${ledger}")
  zc_bench(bench_car_${ledger} bench/bench_car.cpp)
  target_compile_definitions(bench_car_${ledger} PRIVATE ZC_NAME="zc_${ledger}")
endforeach()
target_include_directories(bench_car_v1 BEFORE PRIVATE ${ZC_WAIT_SET_ON_V1}) # it sleeps in a WaitSet
zc_bench(bench_history bench/bench_history.cpp)
zc_bench(bench_wait_set bench/bench_wait_set.cpp)
foreach(bench IN ITEMS bench_direct_v2 bench_ipc_v2 bench_threads_v2 bench_two_processes_v2 bench_car_v2 zc_cost_v2 bench_history bench_wait_set)
  zc_v2(${bench})
endforeach()
