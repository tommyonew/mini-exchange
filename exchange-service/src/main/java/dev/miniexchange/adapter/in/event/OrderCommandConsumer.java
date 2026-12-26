package dev.miniexchange.adapter.in.event;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Reads the commands of section 5.3 from Kafka and gives them to the engine, partition by partition. An error of the
 * engine is never a skip: the batch is not acknowledged, and KafkaConfig delivers it again.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderCommandConsumer {

    private final RunEngineUseCase runEngine;
    private final OrderCommandCodec codec;
    private final MeterRegistry meters;

    @KafkaListener(topics = "#{orderCommandTopic.name()}")
    public void settleBatch(ConsumerRecords<String, String> batch, Acknowledgment acknowledgment) {
        Map<TopicPartition, Throwable> errors = new LinkedHashMap<>();
        for (TopicPartition partition : batch.partitions()) {
            try {
                runEngine.execute(partition.partition(), read(batch.records(partition)));
            } catch (Throwable error) {
                log.error("{} stands still, and its batch comes again every second", partition, error);
                errors.put(partition, error);
            }
        }
        if (!errors.isEmpty()) {
            // Never the error itself: Spring Kafka stops the thread of a listener that throws an Error of the JVM.
            throw new IllegalStateException("The engine failed for " + errors.keySet(),
                    errors.values().iterator().next());
        }
        acknowledgment.acknowledge();
    }

    private List<OrderCommand> read(List<ConsumerRecord<String, String>> messages) {
        return messages.stream().map(message -> codec.read(message.value())).toList();
    }
}
