cmake_minimum_required(VERSION 3.18)
project(binance_consumer)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_COMPILER=/usr/bin/clang++)

set(HOMEBREW_PREFIX "/opt/homebrew")
#list(APPEND CMAKE_PREFIX_PATH "/opt/homebrew")
#list(APPEND CMAKE_MODULE_PATH "/opt/homebrew")
#
#include_directories(/opt/homebrew/lib)
#include_directories(/opt/homebrew/Cellar/librdkafka/2.12.1/include/librdkafka)

find_path(RDKAFKA_INCLUDE_DIR
        NAMES librdkafka/rdkafka.h
        HINTS "${HOMEBREW_PREFIX}/include"
        REQUIRED)

find_library(RDKAFKA_LIB
        NAMES rdkafka
        HINTS "${HOMEBREW_PREFIX}/lib"
        REQUIRED)

find_library(RDKAFKAXX_LIB
        NAMES rdkafka++
        HINTS "${HOMEBREW_PREFIX}/lib"
        REQUIRED)

include(FetchContent)

FetchContent_Declare(
    websocketpp
    GIT_REPOSITORY https://github.com/zaphoyd/websocketpp.git
    GIT_TAG "0.8.2"
)

FetchContent_MakeAvailable(websocketpp)
add_library(websocketpp INTERFACE)
target_include_directories(websocketpp INTERFACE ${websocketpp_SOURCE_DIR})

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)
#find_package(RdKafka REQUIRED)

add_executable(binance_consumer
        main.cpp
        include/root_certificates.h
        src/session.cpp
        include/session.h
        include/kafka_client.h
        include/session_controller.h
        include/namespaces.h)

target_include_directories(binance_consumer PRIVATE "${RDKAFKA_INCLUDE_DIR}")
target_link_libraries(binance_consumer PRIVATE
    websocketpp
#    librdkafka
    OpenSSL::SSL
    Threads::Threads
    "${RDKAFKAXX_LIB}"   # e.g. /opt/homebrew/lib/librdkafka++.dylib
    "${RDKAFKA_LIB}"     # e.g. /opt/homebrew/lib/librdkafka.dylib
#RdKafka::rdkafka++
#    RdKafka::rdkafka
)

