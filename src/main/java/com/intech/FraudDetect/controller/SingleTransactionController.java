package com.intech.FraudDetect.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.intech.FraudDetect.events.Transaction;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;

// Sends one transaction, so you can choose the user and the amount in Swagger.
@RestController
public class SingleTransactionController {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper mapper = new ObjectMapper();

    public SingleTransactionController(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/api/transactions/single")
    public Transaction sendOne(@RequestParam String userId,
                               @RequestParam double amount) throws Exception {
        Transaction txn = new Transaction("txn-" + System.currentTimeMillis(),
                userId, amount, LocalDateTime.now().toString());

        kafkaTemplate.send("transactions", txn.transactionId(),
                mapper.writeValueAsString(txn));
        return txn;
    }
}
