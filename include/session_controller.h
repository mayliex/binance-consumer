//
// Created by Ismail Ibragim on 12.11.2025.
//

#ifndef BINANCE_CONSUMER_SESSION_CONTROLLER_H
#define BINANCE_CONSUMER_SESSION_CONTROLLER_H
#include "../include/root_certificates.h"
#include "kafka_client.h"
#include "session.h"

#include <boost/asio/io_context.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/asio/ssl.hpp>
#include <iostream>
#include <memory>

class session_controller {
    std::shared_ptr<kafka_client> kafka_client_;

    // The io_context is required for all I/O
    boost::asio::io_context ioc_;

    // The SSL context is required, and holds certificates
    ssl::context ctx_{ssl::context::tlsv12_client};
public:
    session_controller(const std::shared_ptr<kafka_client> &kafka_client):
        kafka_client_(kafka_client) {}

    void run(const char* host, const char* port, const char* endpoint, const char* kafka_topic) {
        // Verify the remote server's certificate
        ctx_.set_verify_mode(ssl::verify_peer);

        // This holds the root certificate used for verification
        load_root_certificates(ctx_);

        // Launch the asynchronous operation
        std::make_shared<session>(ioc_, ctx_, kafka_client_, kafka_topic)->run(host, port, endpoint);

        // Run the I/O service. The call will return when
        // the socket is closed.
        ioc_.run();
    }
};


#endif //BINANCE_CONSUMER_SESSION_CONTROLLER_H