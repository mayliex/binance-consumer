//
// Created by Ismail Ibragim on 12.11.2025.
//

#ifndef BINANCE_CONSUMER_KAFKA_CLIENT_NEW_H
#define BINANCE_CONSUMER_KAFKA_CLIENT_NEW_H

#include <iostream>

#include "rdkafkacpp.h"


class kafka_client {
    RdKafka::Conf* conf_;
    RdKafka::Producer* producer_;

public:
    explicit kafka_client(const char* hostname) {
        std::string errstr;

        conf_ = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);

        if (conf_->set("client.id", "binance_consumer", errstr) != RdKafka::Conf::CONF_OK) {
            std::cerr << errstr << std::endl;
            exit(1);
        }

        if (conf_->set("bootstrap.servers", hostname, errstr) != RdKafka::Conf::CONF_OK) {
            std::cerr << errstr << std::endl;
            exit(1);
        }

        producer_ = RdKafka::Producer::create(conf_, errstr);
        if (!producer_) {
            std::cerr << "Failed to create producer: " << errstr << std::endl;
            exit(1);
        }

        printf("kafka_client: created\n");
    }

    void write(const char* topic, void* payload, const std::size_t payload_len) const {
        retry:
            const RdKafka::ErrorCode err = producer_->produce(
                /* Topic name */
                topic,
                /* Any Partition: the builtin partitioner will be
                 * used to assign the message to a topic based
                 * on the message key, or random partition if
                 * the key is not set. */
                RdKafka::Topic::PARTITION_UA,
                /* Make a copy of the value */
                RdKafka::Producer::RK_MSG_COPY /* Copy payload */,
                /* Value */
                payload, payload_len,
                /* Key */
                NULL, 0,
                /* Timestamp (defaults to current time) */
                0,
                /* Message headers, if any */
                NULL,
                /* Per-message opaque value passed to
                 * delivery report */
                NULL);
        if (err != RdKafka::ERR_NO_ERROR) {
            std::cerr << "% Failed to produce to topic " << topic << ": "
                      << RdKafka::err2str(err) << std::endl;

            if (err == RdKafka::ERR__QUEUE_FULL) {
                /* If the internal queue is full, wait for
                 * messages to be delivered and then retry.
                 * The internal queue represents both
                 * messages to be sent and messages that have
                 * been sent or failed, awaiting their
                 * delivery report callback to be called.
                 *
                 * The internal queue is limited by the
                 * configuration property
                 * queue.buffering.max.messages and queue.buffering.max.kbytes */
                producer_->poll(1000 /*block for max 1000ms*/);
                goto retry;
            }
        }

        printf("kafka_client: Enqueued message (%lu bytes) for topic %s\n", payload_len, topic);

        producer_->flush(10 * 1000 /* wait for max 10 seconds */);

        if (producer_->outq_len() > 0)
            std::cerr << "% " << producer_->outq_len()
                      << " message(s) were not delivered" << std::endl;

        printf("kafka_client: Message sent (%lu bytes) for topic %s\n", payload_len, topic);
    }
};

#endif //BINANCE_CONSUMER_KAFKA_CLIENT_NEW_H