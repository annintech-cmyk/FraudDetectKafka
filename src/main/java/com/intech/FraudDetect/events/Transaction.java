package com.intech.FraudDetect.events;

public record Transaction(
        String transactionId,
        String userId,
        double amount,
        String timestamp
) {
}
