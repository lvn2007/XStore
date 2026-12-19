# Minimum CMake required
cmake_minimum_required(VERSION 3.20)

# Project
project(XStore)

# Optimization flag
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
# -DNDEBUG is CMake's own Release default and also reaches protobuf and abseil: without it their internal
# consistency checks (e.g. TcParser::VerifyHasBitConsistency, ~6% of the server's CPU on a BatchInsert) run in
# production. Our own checks that must survive it are runtime throws, not assert() (ZMQ_Server.cpp, XStore_SysStats.cpp).
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")

# Warnings. -Wall -Wextra for all targets in this tree; in practice the
# generated protobuf translation units and the vendored third-party headers
# don't trigger these warnings, so the build stays clean without masking real
# warnings in the project's own code. If a future protobuf bump or dependency
# starts warning, exempt it per-file via set_source_files_properties(...)
# COMPILE_OPTIONS -w rather than re-adding a blanket -w.
add_compile_options(-Wall -Wextra)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ccache: content-addressed compile cache, shared across build dirs, git
# worktrees, and CI runners (default ~/.cache/ccache). Cache keys hash the
# full TU source + all flags + compiler version + relevant header state, so
# any change to code or flags is a guaranteed cache miss -- cached builds
# always reflect the latest code. For a truly cold build: CCACHE_DISABLE=1
# (ccache's own switch) or `ccache -C`.
find_program(CCACHE_PROGRAM ccache)
if(CCACHE_PROGRAM)
    set(CMAKE_C_COMPILER_LAUNCHER "${CCACHE_PROGRAM}")
    set(CMAKE_CXX_COMPILER_LAUNCHER "${CCACHE_PROGRAM}")
    message(STATUS "ccache: ${CCACHE_PROGRAM} (compile caching enabled)")
else()
    message(STATUS "ccache: not found -- compiling without cache (apt install ccache)")
endif()

# Build-tree binaries get $ORIGIN-relative RPATH entries instead of absolute
# build-dir paths, so a copied binary + its shared libs (see build.sh's
# staging step) run self-contained without the original build dir existing.
set(CMAKE_BUILD_RPATH_USE_ORIGIN ON)

include(ProcessorCount)
ProcessorCount(_xs_nproc)
if(NOT _xs_nproc)
    set(_xs_nproc 4)
endif()

# Sanitizers for debugging (uncomment when you need to find the bug)
# set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -fsanitize=address -fsanitize=undefined")
# set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address -fsanitize=undefined")

# C++ standard
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
message(STATUS "Build type: ${CMAKE_BUILD_TYPE}")
message(STATUS "Using C++ Standard: ${CMAKE_CXX_STANDARD}")

# Definitions for large files support
add_definitions(-D_LARGEFILE_SOURCE -D_LARGE_FILES -D_FILE_OFFSET_BITS=64)

# WAL batching observability -- a compile-time-gated debug/benchmarking tool
# (per-shard batch-size counters + periodic log line), NOT permanent
# production instrumentation. Off by default: zero cost, nothing compiled
# in. Turn on only for a benchmarking session:
#   cmake -B build -DXSTORE_WAL_STATS=ON
option(XSTORE_WAL_STATS "Enable WAL batching observability counters (compile-time debug/benchmark tool, off by default)" OFF)
if(XSTORE_WAL_STATS)
    add_compile_definitions(XSTORE_WAL_STATS_ENABLED)
endif()

include(FetchContent)

FetchContent_Declare(
        moodycamel_concurrentqueue
        GIT_REPOSITORY https://github.com/cameron314/concurrentqueue.git
        GIT_TAG v1.0.4
)
FetchContent_MakeAvailable(moodycamel_concurrentqueue)

# indicators: header-only progress bars (p-ranav/indicators), for the server's index rebuild / live widen progress
# display. Same pin and override as XBench. Pinned to a release; to upgrade on the fly bump the tag here or configure
# with -DINDICATORS_GIT_TAG=<tag|branch> (e.g. master): FetchContent re-fetches and the headers are picked up on the
# next build. NOTE: v2.3's termcolor.hpp uses uint8_t without including <cstdint>, which newer GCC no longer provides
# transitively: `#include <cstdint>` before any <indicators/...> header (do it in one project wrapper header).
set(INDICATORS_GIT_TAG "v2.3" CACHE STRING "Git tag/branch for p-ranav/indicators (bump to upgrade)")
FetchContent_Declare(
        indicators
        GIT_REPOSITORY https://github.com/p-ranav/indicators.git
        GIT_TAG ${INDICATORS_GIT_TAG}
        GIT_SHALLOW TRUE)
FetchContent_MakeAvailable(indicators)

add_library(moodycamel INTERFACE)
target_include_directories(moodycamel INTERFACE ${moodycamel_concurrentqueue_SOURCE_DIR})

# ------------------------------------------------------------------
# Dependencies (protobuf, libzmq) -- self-contained by default
# ------------------------------------------------------------------
# Both are fetched & built from source (pinned) so a fresh machine needs only
# a C/C++ toolchain, cmake and git -- no `apt install libprotobuf-dev
# libzmq3-dev`, no hand-built protobuf. Flip the switch OFF to use a
# preinstalled copy instead (protobuf must install protobuf-config.cmake so
# the protobuf::libprotobuf / protobuf::protoc imported targets exist; zmq
# just needs libzmq + <zmq.h>).

# --- Protobuf (pinned to the v35.1 release tag == commit 35cd01f) ---
option(XSTORE_FETCH_PROTOBUF "Fetch & build protobuf from source instead of a system install" ON)

if(TARGET protobuf::libprotobuf)
    message(STATUS "Protobuf: using pre-existing protobuf target")
elseif(XSTORE_FETCH_PROTOBUF)
    set(protobuf_BUILD_TESTS       OFF CACHE BOOL "" FORCE)
    set(protobuf_BUILD_EXAMPLES    OFF CACHE BOOL "" FORCE)
    set(protobuf_BUILD_CONTRIB     OFF CACHE BOOL "" FORCE)
    set(protobuf_BUILD_SHARED_LIBS ON  CACHE BOOL "" FORCE)
    # Force protobuf to fetch & build its own pinned abseil/zlib/upb instead of
    # picking up a possibly-older system copy (an old system absl lacks newer
    # targets like absl::absl_check and breaks the link).
    set(protobuf_FORCE_FETCH_DEPENDENCIES ON CACHE BOOL "" FORCE)
    FetchContent_Declare(
            protobuf
            GIT_REPOSITORY https://github.com/protocolbuffers/protobuf.git
            GIT_TAG v35.1
            GIT_SHALLOW ON
    )
    FetchContent_MakeAvailable(protobuf)
    message(STATUS "Protobuf: fetched & building from source (v35.1)")
else()
    find_package(Protobuf CONFIG REQUIRED)
    message(STATUS "Protobuf: using system install ${Protobuf_VERSION}")
endif()

# --- libsodium (pinned to the 1.0.18 release) ---
# Needed only by libzmq's CURVE support (WITH_LIBSODIUM, below). libsodium
# ships no CMake build in its releases (autotools only), so it is configured
# & built out-of-band at configure time -- a one-time, ~minute step cached by
# the presence of the built library (same pattern XBench uses for OpenSSL).
# The SODIUM_* variables are pre-set so libzmq's Findsodium.cmake
# (find_path/find_library) skips its search and uses these instead of
# requiring a system libsodium-dev.
option(XSTORE_FETCH_SODIUM "Fetch & build libsodium from source instead of a system install" ON)

if(TARGET libsodium)
    message(STATUS "libsodium: using pre-existing libsodium target")
elseif(XSTORE_FETCH_SODIUM)
    FetchContent_Declare(
            libsodium
            URL https://github.com/jedisct1/libsodium/releases/download/1.0.18-RELEASE/libsodium-1.0.18.tar.gz
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    )
    FetchContent_GetProperties(libsodium)
    if(NOT libsodium_POPULATED)
        FetchContent_Populate(libsodium)
    endif()
    set(_xs_sodium_prefix ${CMAKE_BINARY_DIR}/_deps/libsodium-install)
    if(NOT EXISTS "${_xs_sodium_prefix}/lib/libsodium.a")
        message(STATUS "libsodium: building from source (1.0.18, static) -- one-time step")
        # --with-pic is required: libzmq is built as a shared library and
        # links this static archive into libzmq.so. Without it libtool puts
        # non-PIC objects in libsodium.a and the link fails with
        # "relocation R_X86_64_PC32 ... can not be used when making a shared
        # object".
        execute_process(
                COMMAND ${libsodium_SOURCE_DIR}/configure --prefix=${_xs_sodium_prefix}
                        --enable-shared=no --enable-static=yes --with-pic
                WORKING_DIRECTORY ${libsodium_SOURCE_DIR}
                RESULT_VARIABLE _xs_sodium_result)
        if(NOT _xs_sodium_result EQUAL 0)
            message(FATAL_ERROR
                "libsodium configure step failed. "
                "Delete ${CMAKE_BINARY_DIR}/_deps/libsodium-* and reconfigure.")
        endif()
        execute_process(
                COMMAND make -j${_xs_nproc}
                WORKING_DIRECTORY ${libsodium_SOURCE_DIR}
                RESULT_VARIABLE _xs_sodium_result)
        if(NOT _xs_sodium_result EQUAL 0)
            message(FATAL_ERROR
                "libsodium build step failed. "
                "Delete ${CMAKE_BINARY_DIR}/_deps/libsodium-* and reconfigure.")
        endif()
        execute_process(
                COMMAND make install
                WORKING_DIRECTORY ${libsodium_SOURCE_DIR}
                RESULT_VARIABLE _xs_sodium_result)
        if(NOT _xs_sodium_result EQUAL 0)
            message(FATAL_ERROR
                "libsodium install step failed. "
                "Delete ${CMAKE_BINARY_DIR}/_deps/libsodium-* and reconfigure.")
        endif()
    endif()
    set(SODIUM_INCLUDE_DIRS "${_xs_sodium_prefix}/include" CACHE PATH "" FORCE)
    set(SODIUM_LIBRARIES "${_xs_sodium_prefix}/lib/libsodium.a" CACHE FILEPATH "" FORCE)
    message(STATUS "libsodium: built from source (1.0.18, static)")
else()
    # libzmq's Findsodium.cmake then resolves the system libsodium via
    # pkg-config (i.e. libsodium-dev must be installed).
endif()

# --- jemalloc (pinned to the 5.4.0 release; process allocator for the
# server + perf tests only -- see docs/XStore_Technical_Reference.md section 4.17) ---
option(XSTORE_USE_JEMALLOC "Link jemalloc (fetched, pinned 5.4.0) as the process allocator for the server and perf tests" ON)
# thp:always costs ~2x steady-state RSS; ARM boards (Raspberry Pi) have little RAM, so there it defaults to OFF. Pass -DXSTORE_JEMALLOC_THP=ON/OFF to override.
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64|arm)")
    set(_xs_thp_default OFF)
else()
    set(_xs_thp_default ON)
endif()
option(XSTORE_JEMALLOC_THP "jemalloc heap on transparent huge pages (thp:always): +23% BatchInsert / +45% RangeInsert, ~2x steady-state RSS (default OFF on ARM)" ${_xs_thp_default})

if("${CMAKE_CXX_FLAGS}" MATCHES "-fsanitize" OR "${CMAKE_EXE_LINKER_FLAGS}" MATCHES "-fsanitize")
    set(XSTORE_USE_JEMALLOC OFF)
    message(STATUS "jemalloc: disabled (sanitizer flags detected in CMAKE_CXX_FLAGS/CMAKE_EXE_LINKER_FLAGS)")
elseif(XSTORE_USE_JEMALLOC)
    FetchContent_Declare(
            jemalloc
            URL https://github.com/jemalloc/jemalloc/releases/download/5.4.0/jemalloc-5.4.0.tar.bz2
            URL_HASH SHA256=200776fac271093e7c2f21edd6d62657ecd2be578d9328633f2a86bfa6ef4f1d
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    )
    FetchContent_GetProperties(jemalloc)
    if(NOT jemalloc_POPULATED)
        FetchContent_Populate(jemalloc)
    endif()
    set(_xs_jemalloc_prefix ${CMAKE_BINARY_DIR}/_deps/jemalloc-install)
    if(NOT EXISTS "${_xs_jemalloc_prefix}/lib/libjemalloc_pic.a")
        message(STATUS "jemalloc: building from source (5.4.0, static) -- one-time step (~1-2 min)")
        execute_process(
                COMMAND ${jemalloc_SOURCE_DIR}/configure --prefix=${_xs_jemalloc_prefix} --disable-cxx
                WORKING_DIRECTORY ${jemalloc_SOURCE_DIR}
                RESULT_VARIABLE _xs_jemalloc_result)
        if(NOT _xs_jemalloc_result EQUAL 0)
            message(FATAL_ERROR
                "jemalloc configure step failed. "
                "Delete ${CMAKE_BINARY_DIR}/_deps/jemalloc-* and reconfigure.")
        endif()
        execute_process(
                COMMAND make -j${_xs_nproc}
                WORKING_DIRECTORY ${jemalloc_SOURCE_DIR}
                RESULT_VARIABLE _xs_jemalloc_result)
        if(NOT _xs_jemalloc_result EQUAL 0)
            message(FATAL_ERROR
                "jemalloc build step failed. "
                "Delete ${CMAKE_BINARY_DIR}/_deps/jemalloc-* and reconfigure.")
        endif()
        execute_process(
                COMMAND make install_lib_static install_include
                WORKING_DIRECTORY ${jemalloc_SOURCE_DIR}
                RESULT_VARIABLE _xs_jemalloc_result)
        if(NOT _xs_jemalloc_result EQUAL 0)
            # Fallback: some jemalloc releases name the target differently;
            # `make install` covers static lib + headers (+ docs/shared lib
            # we don't need) in one shot.
            execute_process(
                    COMMAND make install
                    WORKING_DIRECTORY ${jemalloc_SOURCE_DIR}
                    RESULT_VARIABLE _xs_jemalloc_result)
            if(NOT _xs_jemalloc_result EQUAL 0)
                message(FATAL_ERROR
                    "jemalloc install step failed. "
                    "Delete ${CMAKE_BINARY_DIR}/_deps/jemalloc-* and reconfigure.")
            endif()
        endif()
    endif()
    add_library(jemalloc::jemalloc STATIC IMPORTED)
    set_target_properties(jemalloc::jemalloc PROPERTIES
            IMPORTED_LOCATION "${_xs_jemalloc_prefix}/lib/libjemalloc_pic.a"
            INTERFACE_LINK_LIBRARIES "pthread;dl")
    message(STATUS "jemalloc: fetched & linked (5.4.0) -- server + perf tests; THP ${XSTORE_JEMALLOC_THP}")
else()
    message(STATUS "jemalloc: disabled (XSTORE_USE_JEMALLOC=OFF)")
endif()

# --- libzmq (C library; the cppzmq C++ headers are vendored in third_party) ---
option(XSTORE_FETCH_ZMQ "Fetch & build libzmq from source instead of a system install" ON)

if(TARGET zmq)
    message(STATUS "ZMQ: using pre-existing zmq target")
elseif(XSTORE_FETCH_ZMQ)
    set(BUILD_SHARED   ON  CACHE BOOL "" FORCE)
    # libzmq 4.3.5's CMake build requires both WITH_LIBSODIUM and ENABLE_CURVE
    # to be ON for ZMQ_HAVE_CURVE to be defined; its Findsodium.cmake then
    # resolves the in-tree libsodium via the SODIUM_* variables pre-set above
    # (or a system libsodium-dev when XSTORE_FETCH_SODIUM=OFF). Without both,
    # CURVE support is not compiled in.
    set(WITH_LIBSODIUM ON  CACHE BOOL "" FORCE)
    set(ENABLE_CURVE   ON  CACHE BOOL "" FORCE)
    set(WITH_TLS       OFF CACHE BOOL "" FORCE)
    set(BUILD_TESTS    OFF CACHE BOOL "" FORCE)
    set(BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(
            zmq
            GIT_REPOSITORY https://github.com/zeromq/libzmq.git
            GIT_TAG v4.3.5
            GIT_SHALLOW ON
    )
    FetchContent_MakeAvailable(zmq)
    add_library(zmq ALIAS libzmq)
    message(STATUS "ZMQ: fetched & building libzmq from source (4.3.5)")
else()
    find_path(ZMQ_INCLUDE_DIR NAMES zmq.h)
    find_library(ZMQ_LIBRARY NAMES zmq)
    if(NOT ZMQ_LIBRARY OR NOT ZMQ_INCLUDE_DIR)
        message(FATAL_ERROR
            "libzmq not found (looked for libzmq + zmq.h). "
            "Install libzmq3-dev, or reconfigure with -DXSTORE_FETCH_ZMQ=ON.")
    endif()
    add_library(zmq SHARED IMPORTED)
    set_target_properties(zmq PROPERTIES
            IMPORTED_LOCATION "${ZMQ_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${ZMQ_INCLUDE_DIR}")
    message(STATUS "ZMQ: using system libzmq ${ZMQ_LIBRARY}")
endif()

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# Vendored third-party headers (spdlog, cppzmq)
include_directories(third_party)

# Protobuf-compiler (imported target from the protobuf build above)
set(_PROTOBUF_PROTOC $<TARGET_FILE:protobuf::protoc>)

# Proto file
get_filename_component(XStore_proto "proto/XStore.proto" ABSOLUTE)
get_filename_component(XStore_proto_path "${XStore_proto}" PATH)

set(PROTO_SRCS "${CMAKE_CURRENT_BINARY_DIR}/XStore.pb.cc")
set(PROTO_HDRS "${CMAKE_CURRENT_BINARY_DIR}/XStore.pb.h")

add_custom_command(
        OUTPUT "${PROTO_SRCS}" "${PROTO_HDRS}"
        COMMAND ${_PROTOBUF_PROTOC} "--experimental_allow_proto3_optional"
        ARGS --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
        -I "${XStore_proto_path}" "${XStore_proto}"
        DEPENDS "${XStore_proto}" protobuf::protoc)

# The generated files are consumed only by xstore_core (defined below, in
# this same directory), so CMake orders this codegen step before their
# compile automatically and runs it exactly once. The xstore_proto_cpp
# target below is kept as a shared ordering point for anything that needs
# the generated files without linking xstore_core.
#
# History, kept because the failure mode is easy to reintroduce: the four
# executables previously each listed PROTO_SRCS/PROTO_HDRS among their own
# sources from the tests/ subdirectory and each got an independent copy of
# this rule in its own directory's Makefile; under a parallel build several
# protoc invocations raced to write the same two output files and a compile
# job could see a missing/half-written XStore.pb.h (reproduced with
# `cmake --build build -j$(nproc)`, never with -j1). Wrapping the rule in
# one real target fixed that. If a future target outside this directory
# needs the generated files, make it depend on xstore_proto_cpp (or on
# xstore_core) -- never list PROTO_SRCS/PROTO_HDRS as its own sources.
# Also note protobuf::protoc in DEPENDS above: protoc comes from the
# protobuf build (fetched or installed), so codegen must not run before it
# exists.
add_custom_target(xstore_proto_cpp DEPENDS "${PROTO_SRCS}" "${PROTO_HDRS}")

# ------------------------------------------------------------------
# Extra protobuf language bindings (opt-in, for out-of-tree ZMQ clients)
# ------------------------------------------------------------------
# C++ is always generated above and compiled into XStore. The rest are
# written to <build>/generated/<lang>/ so client code in other languages can
# consume the same wire protocol. Built-in generators (python, java, ...)
# need no extra tooling; plugin-based ones (c, go, rust, ...) need the
# matching protoc-gen-<lang> on PATH -- if it isn't installed we skip that
# language with a note rather than failing. Node.js/JS has no standard protoc
# generator: ship proto/XStore.proto and parse it with protobuf.js in the
# Node project.
# Generate with: cmake --build build --target gen_proto
set(XSTORE_PROTO_LANGS "cpp" CACHE STRING
    "Comma-separated protobuf languages to generate: cpp,c,python,java,php,ruby,csharp,objc,go,rust (cpp is always compiled into XStore)")

string(REPLACE "," ";" _xstore_proto_langs "${XSTORE_PROTO_LANGS}")
# Built-in generators in the pinned protoc (v35.1); every other language name
# is treated as plugin-based and resolved via protoc-gen-<lang> on PATH.
set(_xstore_proto_builtin cpp java kotlin python php ruby csharp objc)
set(_xstore_proto_gen_targets "")
foreach(_xstore_lang IN LISTS _xstore_proto_langs)
    if(_xstore_lang STREQUAL "cpp")
        continue()   # already generated + compiled into XStore above
    endif()
    list(FIND _xstore_proto_builtin ${_xstore_lang} _xstore_builtin_idx)
    if(_xstore_builtin_idx EQUAL -1)
        string(TOUPPER "${_xstore_lang}" _xstore_lang_upper)
        find_program(_xstore_protoc_gen_${_xstore_lang_upper} NAMES protoc-gen-${_xstore_lang})
        if(NOT _xstore_protoc_gen_${_xstore_lang_upper})
            message(STATUS "gen_proto: protoc-gen-${_xstore_lang} not found on PATH -- skipping ${_xstore_lang} bindings")
            continue()
        endif()
    endif()
    set(_xstore_lang_out "${CMAKE_BINARY_DIR}/generated/${_xstore_lang}")
    file(MAKE_DIRECTORY "${_xstore_lang_out}")
    add_custom_target(gen_proto_${_xstore_lang}
            COMMAND ${_PROTOBUF_PROTOC} --experimental_allow_proto3_optional
                    --${_xstore_lang}_out ${_xstore_lang_out}
                    -I "${XStore_proto_path}" "${XStore_proto}"
            COMMENT "Generating ${_xstore_lang} protobuf bindings -> ${_xstore_lang_out}"
            VERBATIM)
    list(APPEND _xstore_proto_gen_targets gen_proto_${_xstore_lang})
endforeach()
if(_xstore_proto_gen_targets)
    add_custom_target(gen_proto DEPENDS ${_xstore_proto_gen_targets})
    message(STATUS "gen_proto: will generate bindings for: ${XSTORE_PROTO_LANGS}")
endif()

# Include generated *.pb.h files (protobuf's own headers come via the
# protobuf::libprotobuf target's INTERFACE include dirs, not a global include)
include_directories(${CMAKE_CURRENT_BINARY_DIR})

include_directories(.)
include_directories(include)
include_directories(src)

# ------------------------------------------------------------------
# Libraries
# ------------------------------------------------------------------
# --- zstd (wire compression, and the frozen blocks of the cold-block compression project) ---
# Static, fetched by default (the research host has only libzstd.so.1, no zstd.h). -DXSTORE_FETCH_ZSTD=OFF uses the system libzstd-dev.
# Behind a machine with no network: -DFETCHCONTENT_SOURCE_DIR_ZSTD=<extracted zstd-1.5.6 tree>.
option(XSTORE_FETCH_ZSTD "Fetch & build zstd from source instead of a system install" ON)
if(NOT TARGET xstore_zstd)
    if(XSTORE_FETCH_ZSTD)
        FetchContent_Declare(
                zstd
                URL https://github.com/facebook/zstd/releases/download/v1.5.6/zstd-1.5.6.tar.gz
                DOWNLOAD_EXTRACT_TIMESTAMP TRUE
                SOURCE_SUBDIR build/cmake
        )
        set(ZSTD_BUILD_PROGRAMS OFF CACHE BOOL "" FORCE)
        set(ZSTD_BUILD_TESTS OFF CACHE BOOL "" FORCE)
        set(ZSTD_BUILD_CONTRIB OFF CACHE BOOL "" FORCE)
        set(ZSTD_BUILD_SHARED OFF CACHE BOOL "" FORCE)
        set(ZSTD_BUILD_STATIC ON CACHE BOOL "" FORCE)
        set(ZSTD_LEGACY_SUPPORT OFF CACHE BOOL "" FORCE)
        FetchContent_MakeAvailable(zstd)
        add_library(xstore_zstd INTERFACE)
        target_link_libraries(xstore_zstd INTERFACE libzstd_static)
        target_include_directories(xstore_zstd INTERFACE ${zstd_SOURCE_DIR}/lib)
    else()
        find_package(PkgConfig REQUIRED)
        pkg_check_modules(XSTORE_ZSTD REQUIRED IMPORTED_TARGET libzstd)
        add_library(xstore_zstd INTERFACE)
        target_link_libraries(xstore_zstd INTERFACE PkgConfig::XSTORE_ZSTD)
    endif()
endif()

# The core is one static lib, not the same ~15 sources pasted into every
# executable: before this refactor each consumer (XStore, xstore_tests,
# xstore_network_tests, xstore_perf_tests) compiled its own copy of the
# core -- one header edit meant ~55 recompiles + 4 relinks. Now the core
# compiles once and every consumer links it. The generated XStore.pb.cc is
# a source of this lib, defined in the same directory as its
# add_custom_command, so CMake orders the codegen before its compile and
# runs it exactly once. (Links are PUBLIC: this is a static lib, so
# consumers need these at final link too.)
add_library(xstore_core STATIC
        include/XStore/XStore_Internal.h src/XStore/XStore_Internal.cpp
        include/XStore/XStore_RowLayout.h src/XStore/XStore_RowLayout.cpp
        include/XStore/XStore_Config.h src/XStore/XStore_Config.cpp
        src/XStore/XStore_Management.cpp
        src/XStore/XStore_DeferredFold.cpp
        include/XStore/XStore_IndexRun.h
        src/XStore/XStore_PendingMap.cpp
        include/XStore/XStore_PendingMap.h
        src/XStore/XStore_Indexer.cpp
        include/XStore/XStore_Indexer.h
        src/XStore/XStore_RebuildProgress.cpp
        src/XStore/XStore_LiveWidenGovernor.cpp
        include/XStore/XStore_LiveWidenGovernor.h
        src/XStore/XStore_LiveWidenLoadSource.cpp
        include/XStore/XStore_LiveWidenLoadSource.h
        src/XStore/XStore_CpuJiffies.cpp
        include/XStore/XStore_CpuJiffies.h
        include/XStore/XStore_RebuildProgress.h
        include/XStore/XStore_ProgressBar.h
        src/XStore/XStore_DirLock.cpp
        include/XStore/XStore_DirLock.h
        src/XStore/XStore_IO.cpp
        src/XStore/XStore_Wal.cpp
        src/XStore/XStore_WalRing.cpp
        include/XStore/XStore_WalRing.h
        src/XStore/XStore_WalCheckpoint.cpp
        include/XStore/XStore_WalCheckpoint.h
        src/XStore/XStore_ZoneMap.cpp
        src/XStore/XStore_ExtentWarm.cpp
        include/XStore/XStore_ExtentWarm.h
        src/XStore/XStore_CatIdx.cpp
        src/XStore/XStore_PatternMatch.cpp
        include/XStore/XStore_PatternMatch.h
        src/XStore/XStore_Crc32c.cpp
        src/XStore/XStore_FrozenBlock.cpp
        include/XStore/XStore_FrozenBlock.h
        src/XStore/XStore_FrozenColumns.cpp
        include/XStore/XStore_FrozenColumns.h
        src/XStore/XStore_FreezeMap.cpp
        include/XStore/XStore_FreezeMap.h
        src/XStore/XStore_FrozenFile.cpp
        include/XStore/XStore_FrozenFile.h
        src/XStore/XStore_FreezeAdmin.cpp
        src/XStore/XStore_AutoFreezer.cpp
        include/XStore/XStore_AutoFreezer.h
        src/XStore/XStore_SysStats.cpp
        include/XStore/XStore_SysStats.h
        src/XStore/XStore_UnaryOps.cpp
        src/XStore/XStore_PreadPool.cpp
        include/XStore/XStore_PreadPool.h
        src/XStore/XStore_BatchOps.cpp
        src/XStore/XStore_MemoryPool.cpp
        include/XStore/XStore_MemoryPool.h
        src/XStore/XStore_RangeOps.cpp
        src/XStore/XStore_Aggregates.cpp
        src/XStore/XStore_ExactAggregates.cpp
        include/XStore/XStore_ExactAggregates.h
        src/XStore/XStore_PatternOps.cpp
        include/XStore/XStore.h
        include/DataStructs/ValueStruct.h
        src/DataStructs/TimeStruct.cpp
        include/DataStructs/TimeStruct.h
        src/DataStructs/FileRangeLock.cpp
        include/DataStructs/FileRangeLock.h
        include/Logger/Logger.h
        ${PROTO_SRCS} ${PROTO_HDRS})
# zmq: XStore_SysStats.cpp (in this library) includes zmq.hpp -> <zmq.h>. Without this link the fetched libzmq's
# include directory is not on xstore_core's path, and a machine without the system libzmq3-dev cannot compile it.
target_link_libraries(xstore_core PUBLIC protobuf::libprotobuf moodycamel Threads::Threads "stdc++fs" zmq indicators::indicators xstore_zstd)
if(TARGET absl::log_internal_check_op)
    target_link_libraries(xstore_core PUBLIC absl::log_internal_check_op)
endif()

# --- RE2 (pinned to the 2025-11-05 release) --- FindByPattern's PATTERN_REGEX mode.
# Fetched & built from source by default, like protobuf/sodium above, so a
# fresh machine needs no `apt install libre2-dev`. RE2 only calls
# find_package(absl) when absl::base doesn't exist yet -- protobuf's fetch
# above already defined it, so RE2 builds against protobuf's own Abseil and
# the binary carries exactly one Abseil. OFF -> system RE2 via pkg-config.
# With no RE2 at all the server still builds and REGEX requests get
# "[ERROR] ... built without RE2".
option(XSTORE_FETCH_RE2 "Fetch & build RE2 from source instead of a system install" ON)

if(XSTORE_FETCH_RE2 AND CMAKE_VERSION VERSION_LESS 3.22)
    message(STATUS "RE2: CMake ${CMAKE_VERSION} < 3.22 (RE2's minimum) -- FindByPattern REGEX mode disabled")
elseif(XSTORE_FETCH_RE2 AND NOT TARGET absl::base)
    message(STATUS "RE2: no Abseil targets in this build (protobuf not fetched?) -- FindByPattern REGEX mode disabled")
elseif(XSTORE_FETCH_RE2)
    set(RE2_BUILD_TESTING OFF CACHE BOOL "" FORCE)
    set(RE2_INSTALL       OFF CACHE BOOL "" FORCE)  # its install(EXPORT) can't reference protobuf's non-exported absl targets
    FetchContent_Declare(
            re2
            GIT_REPOSITORY https://github.com/google/re2.git
            GIT_TAG 2025-11-05
            GIT_SHALLOW ON
    )
    FetchContent_MakeAvailable(re2)
    target_link_libraries(xstore_core PUBLIC re2::re2)
    target_compile_definitions(xstore_core PUBLIC XSTORE_HAVE_RE2)
    message(STATUS "RE2: fetched & building from source (2025-11-05) -- FindByPattern REGEX mode enabled")
else()
    find_package(PkgConfig QUIET)
    if(PKG_CONFIG_FOUND)
        pkg_check_modules(RE2 QUIET IMPORTED_TARGET re2)
    endif()
    if(RE2_FOUND)
        target_link_libraries(xstore_core PUBLIC PkgConfig::RE2)
        target_compile_definitions(xstore_core PUBLIC XSTORE_HAVE_RE2)
        message(STATUS "RE2: using system install ${RE2_VERSION} -- FindByPattern REGEX mode enabled")
    else()
        message(STATUS "RE2: not found -- FindByPattern REGEX mode disabled")
    endif()
endif()

# CURVE key handling -- pure zmq + std, no protobuf, no core. Shared by the
# server, the xstore-keys CLI, and their tests.
add_library(xstore_curve STATIC
        include/Networking/XStore_Curve.h src/XStore_Networking/XStore_Curve.cpp
        third_party/zmq_addon.hpp)
target_link_libraries(xstore_curve PUBLIC zmq "stdc++fs")

# The ZMQ wire-protocol server. Needs the core (XStore class) + curve keys.
add_library(xstore_network STATIC
        include/Networking/ZMQ_Server.h src/XStore_Networking/ZMQ_Server.cpp
        include/Networking/ZMQ_Broker.h src/XStore_Networking/ZMQ_Broker.cpp
        third_party/zmq.hpp third_party/zhelpers.hpp)
target_link_libraries(xstore_network PUBLIC xstore_core xstore_curve zmq)

add_executable(XStore src/main.cpp third_party/argparse/argparse.hpp)
target_link_libraries(XStore PRIVATE xstore_network)
if(XSTORE_USE_JEMALLOC)
    target_sources(XStore PRIVATE src/XStore_Alloc/jemalloc_conf.cpp)
    target_compile_definitions(XStore PRIVATE XSTORE_JEMALLOC_THP=$<BOOL:${XSTORE_JEMALLOC_THP}>)
    target_link_libraries(XStore PRIVATE jemalloc::jemalloc)
    # Nothing in our own TUs references "malloc" directly (allocation goes
    # through operator new/delete in libstdc++.so), so the plain archive
    # link above never has an undefined "malloc" to resolve and jemalloc's
    # object files are silently dropped. --whole-archive forces every
    # symbol (malloc/free/calloc/realloc/...) into the binary so they
    # interpose glibc's at dynamic-link time.
    target_link_options(XStore PRIVATE "-Wl,--whole-archive,$<TARGET_FILE:jemalloc::jemalloc>,--no-whole-archive")
endif()

add_subdirectory(tools/xstore-keys)

# ------------------------------------------------------------------
# Tests
# ------------------------------------------------------------------
option(XSTORE_BUILD_CLIENT "Build the client_src C++ client library/example" ON)

if(XSTORE_BUILD_CLIENT)
    add_subdirectory(client_src/Cpp)
endif()

option(XSTORE_BUILD_TESTS "Build XStore test suite" ON)

if(XSTORE_BUILD_TESTS)
    FetchContent_Declare(
            googletest
            GIT_REPOSITORY https://github.com/google/googletest.git
            GIT_TAG v1.17.0
    )
    FetchContent_MakeAvailable(googletest)

    enable_testing()
    add_subdirectory(tests)
endif()