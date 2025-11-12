//
// Created by Ismail Ibragim on 12.11.2025.
//

#ifndef BINANCE_CONSUMER_KAFKA_CLIENT_H
#define BINANCE_CONSUMER_KAFKA_CLIENT_H

#include <iostream>
#include <unistd.h>
#include <unordered_map>
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafkacpp.h>

class kafka_client {
    rd_kafka_conf_t* conf_;
    rd_kafka_topic_conf_t* topic_conf_;
    rd_kafka_t* rk_;
    std::unordered_map<char*, rd_kafka_topic_t*> topic_map_;

public:
    kafka_client(const char* hostname) {
        char errstr[512];

        conf_ = rd_kafka_conf_new();


        if (rd_kafka_conf_set(conf_, "client.id", "binance_consumer",
                              errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            fprintf(stderr, "kafka_client: %% %s\n", errstr);
            exit(1);
        }

        if (rd_kafka_conf_set(conf_, "bootstrap.servers", hostname,
                              errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            fprintf(stderr, "kafka_client: %% %s\n", errstr);
            exit(1);
        }

        topic_conf_ = rd_kafka_topic_conf_new();

        if (rd_kafka_topic_conf_set(topic_conf_, "acks", "all",
                              errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            fprintf(stderr, "kafka_client: %% %s\n", errstr);
            exit(1);
        }

        /* Create Kafka consumer handle */
        rd_kafka_t *rk;
        if (!(rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf_,
                               errstr, sizeof(errstr)))) {
            fprintf(stderr, "kafka_client: %% Failed to create new consumer: %s\n", errstr);
            exit(1);
        }

        rk_ = rk;
        printf("kafka_client: created\n");
    }

    void write(char* topic, void* payload, int payload_len, const char* key, int key_len) {
        rd_kafka_topic_t* rkt;
        if (topic_map_.contains(topic)) {
            rkt = topic_map_[topic];
        } else {
            rkt = rd_kafka_topic_new(rk_, topic, topic_conf_);
            topic_map_[topic] = rkt;
        }

        if (rd_kafka_produce(
            rkt,
            RD_KAFKA_PARTITION_UA,
            RD_KAFKA_MSG_F_COPY,
            payload,
            payload_len,
            key,
            key_len,
           NULL) == -1) {
            fprintf(stderr, "%% Failed to produce to topic %s: %s\n",
           topic, rd_kafka_err2str(rd_kafka_errno2err(errno)));
        }
    }
};


#endif //BINANCE_CONSUMER_KAFKA_CLIENT_H