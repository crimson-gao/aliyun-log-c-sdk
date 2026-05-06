cmake_minimum_required(VERSION 3.15)

if(POLICY CMP0091)
    cmake_policy(SET CMP0091 NEW)
endif()

project(log_producer_stability_demo C CXX)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(SDK_ROOT "${CMAKE_CURRENT_LIST_DIR}/../..")
set(USE_STATIC_CURL OFF)

if(DEFINED VCPKG_TARGET_TRIPLET AND VCPKG_TARGET_TRIPLET MATCHES "static")
    set(USE_STATIC_CURL ON)
endif()

set(SDK_SOURCES
    "${SDK_ROOT}/src/hmac-sha.c"
    "${SDK_ROOT}/src/inner_log.c"
    "${SDK_ROOT}/src/log_api.c"
    "${SDK_ROOT}/src/log_builder.c"
    "${SDK_ROOT}/src/log_producer_client.c"
    "${SDK_ROOT}/src/log_producer_common.c"
    "${SDK_ROOT}/src/log_producer_config.c"
    "${SDK_ROOT}/src/log_producer_manager.c"
    "${SDK_ROOT}/src/log_producer_sender.c"
    "${SDK_ROOT}/src/log_queue.c"
    "${SDK_ROOT}/src/log_util.c"
    "${SDK_ROOT}/src/lz4.c"
    "${SDK_ROOT}/src/md5.c"
    "${SDK_ROOT}/src/sds.c"
    "${SDK_ROOT}/src/sha1.c")

find_package(CURL REQUIRED)

add_executable(log_producer_stability_demo
    producer_stability_demo.cpp
    ${SDK_SOURCES})

target_include_directories(log_producer_stability_demo PRIVATE
    "${SDK_ROOT}/src")

if(TARGET CURL::libcurl)
    target_link_libraries(log_producer_stability_demo PRIVATE CURL::libcurl)
else()
    target_include_directories(log_producer_stability_demo PRIVATE
        ${CURL_INCLUDE_DIRS})
    target_link_libraries(log_producer_stability_demo PRIVATE
        ${CURL_LIBRARIES})
endif()

if(WIN32)
    target_compile_definitions(log_producer_stability_demo PRIVATE
        WIN32
        _CRT_SECURE_NO_WARNINGS)
    if(USE_STATIC_CURL)
        target_compile_definitions(log_producer_stability_demo PRIVATE
            CURL_STATICLIB)
    endif()
endif()

if(MSVC)
    if(USE_STATIC_CURL)
        set_property(TARGET log_producer_stability_demo PROPERTY
            MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
    else()
        set_property(TARGET log_producer_stability_demo PROPERTY
            MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>DLL")
    endif()
    target_compile_options(log_producer_stability_demo PRIVATE /W3)
else()
    target_compile_options(log_producer_stability_demo PRIVATE -Wall)
    find_package(Threads REQUIRED)
    target_link_libraries(log_producer_stability_demo PRIVATE Threads::Threads)
endif()
