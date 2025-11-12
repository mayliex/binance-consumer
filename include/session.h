//
// Created by Ismail Ibragim on 12.11.2025.
//

#ifndef BINANCE_CONSUMER_SESSION_H
#define BINANCE_CONSUMER_SESSION_H

#include <utility>

#include "kafka_client.h"
#include "namespaces.h"

class session : public std::enable_shared_from_this<session> {
    tcp::resolver resolver_;
    websocket::stream<ssl::stream<beast::tcp_stream>> ws_;
    beast::flat_buffer buffer_;
    std::string host_;
    std::string endpoint_;
    std::shared_ptr<kafka_client> kafka_client_;
public:

    // Resolver and socket require an io_context
    explicit
    session(net::io_context& ioc, ssl::context& ctx, std::shared_ptr<kafka_client> kc)
        : resolver_(net::make_strand(ioc)),
    ws_(net::make_strand(ioc), ctx),
    kafka_client_(std::move(kc))
    {}

    void
    run(
        char const* host,
        char const* port,
        char const* endpoint);

    void
    on_resolve(
        beast::error_code ec,
        tcp::resolver::results_type results);

    void
    on_connect(beast::error_code ec, tcp::resolver::results_type::endpoint_type ep);

    void
    on_ssl_handshake(beast::error_code ec);

    void
    on_handshake(beast::error_code ec);

    void
    on_write(
        beast::error_code ec,
        std::size_t bytes_transferred);

    void
    on_read(
        beast::error_code ec,
        std::size_t bytes_transferred);

    void
    on_close(beast::error_code ec);
};

#endif //BINANCE_CONSUMER_SESSION_H