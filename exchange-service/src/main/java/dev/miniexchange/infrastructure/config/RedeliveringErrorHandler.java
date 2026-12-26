package dev.miniexchange.infrastructure.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.backoff.BackOff;

/**
 * Goes back to the start of a failed batch when the wait for its next attempt is broken off. Spring Kafka polls while
 * it waits. After most errors of this poll it would go on behind the batch, and the next acknowledgment would skip it.
 */
class RedeliveringErrorHandler extends DefaultErrorHandler {

    RedeliveringErrorHandler(BackOff backOff) {
        super(backOff);
    }

    @Override
    public void handleBatch(Exception error, ConsumerRecords<?, ?> batch, Consumer<?, ?> consumer,
            MessageListenerContainer container, Runnable listener) {
        boolean done = false;
        try {
            super.handleBatch(error, batch, consumer, container, listener);
            done = true;
        } finally {
            if (!done) {
                // The Kafka client leaves an interrupt on the thread. Every later acknowledgment would fail on it.
                Thread.interrupted();
                goBack(batch, consumer);
            }
        }
    }

    /** Kafka refuses a new position for a partition that was lost. Its next owner starts at the failed batch anyway. */
    private void goBack(ConsumerRecords<?, ?> batch, Consumer<?, ?> consumer) {
        for (TopicPartition partition : batch.partitions()) {
            if (consumer.assignment().contains(partition)) {
                consumer.seek(partition, batch.records(partition).get(0).offset());
            }
        }
    }
}
