package dev.miniexchange.adapter.out.event;

import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.application.port.out.PublishCommandsPort;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Sends commands to Kafka. The partition comes from the row and never from a hash of the key. With another number of
 * partitions, a hash would send a symbol to another engine.
 */
@Component
public class OrderCommandKafkaProducer implements PublishCommandsPort {

    private final KafkaTemplate<String, String> kafka;
    private final NewTopic orderCommandTopic;
    private final Duration limit;

    public OrderCommandKafkaProducer(KafkaTemplate<String, String> kafka, NewTopic orderCommandTopic,
            @Value("${spring.kafka.producer.properties.max.block.ms}") Duration longestSend,
            @Value("${spring.kafka.producer.properties.delivery.timeout.ms}") Duration longestDelivery) {
        this.kafka = kafka;
        this.orderCommandTopic = orderCommandTopic;
        this.limit = longestSend.plus(longestDelivery);
    }

    /** Without a broker, send blocks and then throws. So the first such row ends the batch, and no other row waits. */
    @Override
    public void publish(List<OutboxRow> rows) {
        long start = System.nanoTime();
        CompletableFuture<?>[] confirmations = rows.stream().map(this::send).toArray(CompletableFuture[]::new);
        try {
            // The client has its own limit, but it does not use it as long as the broker gives it no producer id.
            CompletableFuture.allOf(confirmations)
                    .get(limit.toNanos() - (System.nanoTime() - start), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw notConfirmed(rows, e);
        } catch (ExecutionException | TimeoutException e) {
            throw notConfirmed(rows, e);
        }
    }

    private CompletableFuture<SendResult<String, String>> send(OutboxRow row) {
        return kafka.send(orderCommandTopic.name(), row.partitionId(), row.key(), row.payload());
    }

    private static KafkaException notConfirmed(List<OutboxRow> rows, Exception cause) {
        return new KafkaException("Kafka did not confirm all outbox rows from %d to %d"
                .formatted(rows.get(0).id(), rows.get(rows.size() - 1).id()), cause);
    }
}
