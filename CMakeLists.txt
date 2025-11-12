cmake_minimum_required(VERSION 3.18)
project(binance_consumer)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_COMPILER=/usr/bin/clang++)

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

add_executable(binance_consumer
        main.cpp
        include/root_certificates.h
        src/session.cpp
        include/session.h
        include/kafka_client.h
        dependencies/librdkafka/rdkafkacpp.h
        dependencies/librdkafka/rdkafka.h
        include/session_controller.h
        include/namespaces.h)

target_link_libraries(binance_consumer PRIVATE
    websocketpp
    OpenSSL::SSL
    Threads::Threads
)

