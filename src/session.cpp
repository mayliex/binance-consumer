//
// Created by Ismail Ibragim on 12.11.2025.
//

#include "../include/session.h"

#include <iostream>
#include <thread>

// Report a failure
void
fail(beast::error_code ec, char const* what)
{
    std::cerr << what << ": " << ec.message() << "\n";
}


// Start the asynchronous operation
void
session::run(
    char const* host,
    char const* port,
    char const* endpoint)
{
    // Set SNI Hostname (many hosts need this to handshake successfully)
    if(! SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), host))
    {
        beast::error_code ec{
            static_cast<int>(::ERR_get_error()),
            net::error::get_ssl_category()};
        std::cerr << ec.message() << "\n";
        return;
    }

    // Set the expected hostname in the peer certificate for verification
    ws_.next_layer().set_verify_callback(ssl::host_name_verification(host));

    // Save these for later
    host_ = host;
    endpoint_ = endpoint;

    // Look up the domain name
    resolver_.async_resolve(
        host,
        port,
        beast::bind_front_handler(
            &session::on_resolve,
            shared_from_this()));
}

void
session::on_resolve(
    beast::error_code ec,
    tcp::resolver::results_type results)
{
    if(ec)
        return fail(ec, "resolve");

    // Set a timeout on the operation
    beast::get_lowest_layer(ws_).expires_after(std::chrono::seconds(30));

    // Make the connection on the IP address we get from a lookup
    beast::get_lowest_layer(ws_).async_connect(
        results,
        beast::bind_front_handler(
            &session::on_connect,
            shared_from_this()));

    printf("on_resolve successful\n");
}

void
session::on_connect(beast::error_code ec, tcp::resolver::results_type::endpoint_type ep)
{
    if(ec)
        return fail(ec, "connect");

    printf("on_connect started\n");

    // Set a timeout on the operation
    beast::get_lowest_layer(ws_).expires_after(std::chrono::seconds(30));

    // Update the host_ string. This will provide the value of the
    // Host HTTP header during the WebSocket handshake.
    // See https://tools.ietf.org/html/rfc7230#section-5.4
    host_ += ':' + std::to_string(ep.port());

    // Perform the SSL handshake
    ws_.next_layer().async_handshake(
        ssl::stream_base::client,
        beast::bind_front_handler(
            &session::on_ssl_handshake,
            shared_from_this()));

    printf("on_connect successful\n");
}

void
session::on_ssl_handshake(beast::error_code ec)
{
    if(ec)
        return fail(ec, "ssl_handshake");

    // Turn off the timeout on the tcp_stream, because
    // the websocket stream has its own timeout system.
    beast::get_lowest_layer(ws_).expires_never();

    // Set suggested timeout settings for the websocket
    ws_.set_option(
        websocket::stream_base::timeout::suggested(
            beast::role_type::client));

    // Set a decorator to change the User-Agent of the handshake
    ws_.set_option(websocket::stream_base::decorator(
        [](websocket::request_type& req)
        {
            req.set(http::field::user_agent,
                std::string(BOOST_BEAST_VERSION_STRING) +
                    " websocket-client-async-ssl");
        }));

    // Perform the websocket handshake
    ws_.async_handshake(host_, endpoint_,
        beast::bind_front_handler(
            &session::on_handshake,
            shared_from_this()));

    printf("ssl_handshake successful\n");
}

void
session::on_handshake(beast::error_code ec)
{
    if(ec)
        return fail(ec, "handshake");
    printf("handshake successful\n");

    // Send the message
    // ws_.async_write(
    //     net::buffer(text_),
    //     beast::bind_front_handler(
    //         &session::on_write,
    //         shared_from_this()));

    ws_.async_read(
        buffer_,
        beast::bind_front_handler(
            &session::on_read,
            shared_from_this()));
}

void
session::on_write(
    beast::error_code ec,
    std::size_t bytes_transferred)
{
    boost::ignore_unused(bytes_transferred);

    if(ec)
        return fail(ec, "write");

    // Read a message into our buffer
    ws_.async_read(
        buffer_,
        beast::bind_front_handler(
            &session::on_read,
            shared_from_this()));
}

void
session::on_read(
    beast::error_code ec,
    std::size_t bytes_transferred)
{
    boost::ignore_unused(bytes_transferred);

    if(ec)
        return fail(ec, "read");

    std::cout << beast::make_printable(buffer_.data()) << " by thread ID:" << std::hash<std::thread::id>()(std::this_thread::get_id()) << std::endl;

    kafka_client_->write("binance_btcusdt", buffer_.data().data(), buffer_.size(), "insert", 6);

    printf("message sent");
    // Close the WebSocket connection
    ws_.async_close(websocket::close_code::normal,
        beast::bind_front_handler(
            &session::on_close,
            shared_from_this()));
}

void
session::on_close(beast::error_code ec)
{
    if(ec)
        return fail(ec, "close");

    // If we get here then the connection is closed gracefully

    // The make_printable() function helps print a ConstBufferSequence
    std::cout << beast::make_printable(buffer_.data()) << std::endl;
}

//------------------------------------------------------------------------------
