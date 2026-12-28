package com.intech.FraudDetect.controller;

import com.intech.FraudDetect.streams.FraudStatsStream;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.TreeMap;

// Reads the state stores. A dashboard can call these endpoints.
@RestController
@RequestMapping("/api/fraud")
public class FraudStatsController {

    private final StreamsBuilderFactoryBean streams;

    public FraudStatsController(StreamsBuilderFactoryBean streams) {
        this.streams = streams;
    }

    @GetMapping("/counts")
    public Map<String, Long> fraudCountPerUser() {
        return readStore(FraudStatsStream.COUNT_STORE);
    }

    @GetMapping("/highest")
    public Map<String, Double> highestAmountPerUser() {
        return readStore(FraudStatsStream.HIGHEST_STORE);
    }

    @GetMapping(value = "/topology", produces = "text/plain")
    public String topology() {
        return streams.getTopology().describe().toString();
    }

    // After a restart, the stores need up to a minute before they can be read.
    @ExceptionHandler(InvalidStateStoreException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public Map<String, String> notReady() {
        return Map.of("message", "The state store is loading. Try again soon.");
    }

    private <V> Map<String, V> readStore(String name) {
        Map<String, V> result = new TreeMap<>();
        var store = streams.getKafkaStreams().store(StoreQueryParameters
                .fromNameAndType(name, QueryableStoreTypes.<String, V>keyValueStore()));
        try (var rows = store.all()) {
            rows.forEachRemaining(row -> result.put(row.key, row.value));
        }
        return result;
    }
}
