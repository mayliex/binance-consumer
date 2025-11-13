//
// Copyright (c) 2016-2019 Vinnie Falco (vinnie dot falco at gmail dot com)
//
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE_1_0.txt or copy at http://www.boost.org/LICENSE_1_0.txt)
//
// Official repository: https://github.com/boostorg/beast
//

//------------------------------------------------------------------------------
//
// Example: WebSocket SSL client, asynchronous
//
//------------------------------------------------------------------------------

#include "include/session_controller.h"
#include "include/kafka_client.h"

int main(int argc, char** argv)
{
    auto const host = "stream.testnet.binance.vision";
    auto const port = "443";
    auto const endpoint = "/ws/btcusdt@trade";

    auto kafka_host = "localhost:19092";
    auto kafka_topic = "binance_btcusdt";

    std::shared_ptr<kafka_client> kc = std::make_shared<kafka_client>(kafka_host);

    session_controller sc{kc};
    sc.run(host, port, endpoint, kafka_topic);

    printf("exited\n");
    return EXIT_SUCCESS;
}