package com.intech.FraudDetect.listener;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// A plain consumer. It is stateless: it reads one message, reacts, and forgets it.
@Component
@Slf4j
public class FraudAlertListener {

    @KafkaListener(topics = "fraud-alerts", groupId = "fraud-notifier")
    public void onFraudAlert(ConsumerRecord<String, String> alert) {
        log.info("Notify the bank: partition={}, offset={}, value={}",
                alert.partition(), alert.offset(), alert.value());
    }
}
