cmake_minimum_required(VERSION 3.18)
project(binance_consumer)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_COMPILER=/usr/bin/clang++)

#set(HOMEBREW_PREFIX "/opt/homebrew")
#list(APPEND CMAKE_PREFIX_PATH "/opt/homebrew")
#list(APPEND CMAKE_MODULE_PATH "/opt/homebrew")
#include_directories(/opt/homebrew/lib)

include(FetchContent)

FetchContent_Declare(
    websocketpp
    GIT_REPOSITORY https://github.com/zaphoyd/websocketpp.git
    GIT_TAG "0.8.2"
)

FetchContent_MakeAvailable(websocketpp)
add_library(websocketpp INTERFACE)
target_include_directories(websocketpp INTERFACE ${websocketpp_SOURCE_DIR})

FetchContent_Declare(
        librdkafka
        GIT_REPOSITORY https://github.com/confluentinc/librdkafka.git
        GIT_TAG "v2.12.1"
)

FetchContent_MakeAvailable(librdkafka)

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

add_executable(binance_consumer
        main.cpp
        include/root_certificates.h
        src/session.cpp
        include/session.h
        include/session_controller.h
        include/namespaces.h
        include/kafka_client.h)

target_include_directories(binance_consumer PRIVATE
    ${librdkafka_SOURCE_DIR}/src
    ${librdkafka_SOURCE_DIR}/src-cpp
)

target_link_libraries(binance_consumer PRIVATE
    websocketpp
    rdkafka++
    rdkafka
    OpenSSL::SSL
    Threads::Threads
)

