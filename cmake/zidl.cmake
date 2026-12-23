# zidl, the IDL compiler of zc::idl, and zc_idl_generate(). zidl runs on Lua 5.4: ZC_LUA names one; otherwise
# CMake looks for lua5.4, lua54 or lua, and when none is 5.4 it downloads Lua's sources from lua.org and builds
# zc_lua (ZC_FETCH_LUA, on in a top-level build). Without Lua the library builds as before, and the IDL
# examples and tests are skipped.
#
#   zc_idl_generate(<target> ROOT <spec tree> DEPLOYMENT <name>)
#
# runs zidl on every .lua file under ROOT and generates the deployment into ${CMAKE_CURRENT_BINARY_DIR}/<target>:
# models.hpp, channels.hpp and <app>/io.hpp. <target> is an INTERFACE library with that include directory; it
# links zc::idl, and builds the headers before anything that links it.

set(ZC_LUA "" CACHE FILEPATH "Lua 5.4 for zidl; empty: find one, or build it from lua.org's sources")
option(ZC_FETCH_LUA "Download and build Lua 5.4 when none is found" ${ZC_IS_TOP_LEVEL})

get_filename_component(ZC_ZIDL_DIR ${CMAKE_CURRENT_LIST_DIR}/../tools/zidl ABSOLUTE)
file(GLOB ZC_ZIDL_SOURCES CONFIGURE_DEPENDS ${ZC_ZIDL_DIR}/*.lua)

function(_zc_lua_is_54 exe out)
  execute_process(COMMAND ${exe} -e "io.write(_VERSION)" OUTPUT_VARIABLE version RESULT_VARIABLE failed
                  ERROR_QUIET)
  if(NOT failed AND version STREQUAL "Lua 5.4")
    set(${out} TRUE PARENT_SCOPE)
  else()
    set(${out} FALSE PARENT_SCOPE)
  endif()
endfunction()

set(ZC_IDL_AVAILABLE FALSE)
if(ZC_LUA)
  _zc_lua_is_54(${ZC_LUA} is_54)
  if(NOT is_54)
    message(FATAL_ERROR "ZC_LUA=${ZC_LUA} is not Lua 5.4")
  endif()
  set(ZC_LUA_COMMAND ${ZC_LUA})
  set(ZC_IDL_AVAILABLE TRUE)
else()
  find_program(ZC_LUA_FOUND NAMES lua5.4 lua54 lua)
  if(ZC_LUA_FOUND)
    _zc_lua_is_54(${ZC_LUA_FOUND} is_54)
    if(is_54)
      set(ZC_LUA_COMMAND ${ZC_LUA_FOUND})
      set(ZC_IDL_AVAILABLE TRUE)
    endif()
  endif()
endif()

if(NOT ZC_IDL_AVAILABLE AND ZC_FETCH_LUA)
  set(lua_version 5.4.7)
  set(lua_dir ${CMAKE_BINARY_DIR}/_deps/lua-${lua_version})
  set(lua_tarball ${CMAKE_BINARY_DIR}/_deps/lua-${lua_version}.tar.gz)
  if(NOT EXISTS ${lua_dir}/src/lua.c)
    file(DOWNLOAD https://www.lua.org/ftp/lua-${lua_version}.tar.gz ${lua_tarball}
         EXPECTED_HASH SHA256=9fbf5e28ef86c69858f6d3d34eccc32e911c1a28b4120ff3e84aaa70cfbf1e30
         STATUS lua_status)
    list(GET lua_status 0 lua_failed)
    if(NOT lua_failed)
      execute_process(COMMAND ${CMAKE_COMMAND} -E tar xzf ${lua_tarball}
                      WORKING_DIRECTORY ${CMAKE_BINARY_DIR}/_deps)
    else()
      file(REMOVE ${lua_tarball})
    endif()
  endif()
  if(EXISTS ${lua_dir}/src/lua.c)
    enable_language(C)
    file(GLOB lua_sources ${lua_dir}/src/*.c)
    list(REMOVE_ITEM lua_sources ${lua_dir}/src/luac.c)
    add_executable(zc_lua ${lua_sources})
    target_compile_definitions(zc_lua PRIVATE LUA_USE_POSIX)
    target_link_libraries(zc_lua PRIVATE m)
    set(ZC_LUA_COMMAND zc_lua) # a target: the commands that run it depend on it
    set(ZC_IDL_AVAILABLE TRUE)
  endif()
endif()

if(ZC_IDL_AVAILABLE)
  message(STATUS "zidl: Lua 5.4 is ${ZC_LUA_COMMAND}")
else()
  message(STATUS "zidl: no Lua 5.4 (set ZC_LUA, or ZC_FETCH_LUA=ON): the IDL examples and tests are skipped")
endif()

function(zc_idl_generate target)
  cmake_parse_arguments(ARG "" "ROOT;DEPLOYMENT" "" ${ARGN})
  if(NOT ARG_ROOT OR NOT ARG_DEPLOYMENT)
    message(FATAL_ERROR "zc_idl_generate(${target} ROOT <spec tree> DEPLOYMENT <name>)")
  endif()
  if(NOT ZC_IDL_AVAILABLE)
    message(FATAL_ERROR "zc_idl_generate(${target}): zidl needs Lua 5.4: set ZC_LUA, or ZC_FETCH_LUA=ON")
  endif()
  get_filename_component(root ${ARG_ROOT} ABSOLUTE)
  set(out ${CMAKE_CURRENT_BINARY_DIR}/${target})
  set(stamp ${CMAKE_CURRENT_BINARY_DIR}/${target}.zidl.stamp)
  file(GLOB_RECURSE specs CONFIGURE_DEPENDS ${root}/*.lua)
  add_custom_command(
    OUTPUT ${stamp}
    COMMAND ${ZC_LUA_COMMAND} ${ZC_ZIDL_DIR}/zidl.lua ${root} generate ${ARG_DEPLOYMENT} ${out}
    COMMAND ${CMAKE_COMMAND} -E touch ${stamp}
    DEPENDS ${specs} ${ZC_ZIDL_SOURCES}
    COMMENT "zidl: deployment ${ARG_DEPLOYMENT} of ${ARG_ROOT}"
    VERBATIM)
  add_custom_target(${target}_generate DEPENDS ${stamp})
  add_library(${target} INTERFACE)
  target_include_directories(${target} INTERFACE ${out})
  target_link_libraries(${target} INTERFACE zc_idl)
  add_dependencies(${target} ${target}_generate)
endfunction()
