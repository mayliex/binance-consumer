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
    const char* kafka_topic_;
public:

    // Resolver and socket require an io_context
    explicit
    session(
        net::io_context& ioc,
        ssl::context& ctx,
        std::shared_ptr<kafka_client> kc,
        const char* kafka_topic)
        :   resolver_(net::make_strand(ioc)),
            ws_(net::make_strand(ioc), ctx),
            kafka_client_(std::move(kc)),
            kafka_topic_(kafka_topic)
    {}

    void
    run(
        char const* host,
        char const* port,
        char const* endpoint);

    void
    on_resolve(
        const beast::error_code &ec,
        const tcp::resolver::results_type& results);

    void
    on_connect(const beast::error_code &ec, const tcp::resolver::results_type::endpoint_type &ep);

    void
    on_ssl_handshake(const beast::error_code &ec);

    void
    on_handshake(const beast::error_code &ec);

    void
    on_write(
        const beast::error_code &ec,
        std::size_t bytes_transferred);

    void
    on_read(
        const beast::error_code &ec,
        std::size_t bytes_transferred);

    void
    on_close(const beast::error_code &ec);
};

#endif //BINANCE_CONSUMER_SESSION_H