package com.intech.FraudDetect.streams;

import com.intech.FraudDetect.events.Transaction;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

// Processor API: remembers the highest suspicious amount for every user.
public class HighestAmountProcessor
        extends ContextualProcessor<String, Transaction, Void, Void> {

    private KeyValueStore<String, Double> store;

    @Override
    public void init(ProcessorContext<Void, Void> context) {
        super.init(context);
        store = context.getStateStore(FraudStatsStream.HIGHEST_STORE);
    }

    @Override
    public void process(Record<String, Transaction> record) {
        double amount = record.value().amount();
        Double highest = store.get(record.key());

        if (highest == null || amount > highest) {
            store.put(record.key(), amount);
        }
    }
}
