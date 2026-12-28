package com.intech.FraudDetect.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

// Tests the whole topology in memory. No Kafka server is needed.
class FraudTopologyTest {

    @Test
    void onlyLargeAmountsAreCounted() {
        StreamsBuilder builder = new StreamsBuilder();
        new FraudDetectionStream().fraudDetectStream(builder);
        new FraudStatsStream().fraudCountPerUser(builder);

        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        try (var driver = new TopologyTestDriver(builder.build(), config)) {
            TestInputTopic<String, String> transactions = driver.createInputTopic(
                    "transactions", new StringSerializer(), new StringSerializer());

            transactions.pipeInput("t1", json("t1", 500));
            transactions.pipeInput("t2", json("t2", 10000));
            transactions.pipeInput("t3", json("t3", 15000));
            transactions.pipeInput("t4", json("t4", 12000));

            var alerts = driver.createOutputTopic(
                    "fraud-alerts", new StringDeserializer(), new StringDeserializer());
            assertEquals(2, alerts.getQueueSize());
            assertEquals(2L, driver.<String, Long>getKeyValueStore(
                    FraudStatsStream.COUNT_STORE).get("USER_7"));
            assertEquals(15000.0, driver.<String, Double>getKeyValueStore(
                    FraudStatsStream.HIGHEST_STORE).get("USER_7"));
        }
    }

    private String json(String id, double amount) {
        return """
                {"transactionId":"%s","userId":"USER_7","amount":%s,"timestamp":"now"}
                """.formatted(id, amount);
    }
}
