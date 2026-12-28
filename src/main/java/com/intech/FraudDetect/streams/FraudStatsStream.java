package com.intech.FraudDetect.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.intech.FraudDetect.events.Transaction;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.Stores;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

// Stateful processing: Kafka Streams remembers a result for every user.
@Configuration
public class FraudStatsStream {

    public static final String COUNT_STORE = "fraud-count-store";
    public static final String HIGHEST_STORE = "highest-amount-store";

    private final ObjectMapper mapper = new ObjectMapper();

    @Bean
    public KTable<String, Long> fraudCountPerUser(StreamsBuilder builder) {

        // Step 1: Read the alerts and use the user id as the key.
        KStream<String, Transaction> alertsByUser = builder
                .<String, String>stream("fraud-alerts")
                .selectKey((transactionId, json) -> read(json).userId())
                .repartition(Repartitioned.as("alerts-by-user"))
                .mapValues(this::read);

        // Step 2: Processor API. We write the logic and use the store ourselves.
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(HIGHEST_STORE),
                Serdes.String(), Serdes.Double()));
        alertsByUser.process(HighestAmountProcessor::new, HIGHEST_STORE);

        // Step 3: Streams DSL. count() creates and updates the store for us.
        return alertsByUser
                .mapValues(Transaction::transactionId)
                .groupByKey()
                .count(Materialized.as(COUNT_STORE));
    }

    private Transaction read(String json) {
        try {
            return mapper.readValue(json, Transaction.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("Not a transaction: " + json, e);
        }
    }
}
