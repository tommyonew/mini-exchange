package dev.miniexchange.adapter.in.event;

import dev.miniexchange.adapter.common.OrderCommandCodec;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** Reads the commands of section 5.3 from Kafka and gives them to the engine, partition by partition. */
@Component
@RequiredArgsConstructor
public class OrderCommandConsumer {

    private final RunEngineUseCase runEngine;
    private final OrderCommandCodec codec;

    @KafkaListener(topics = "#{orderCommandTopic.name()}")
    public void settleBatch(ConsumerRecords<String, String> batch, Acknowledgment acknowledgment) {
        for (TopicPartition partition : batch.partitions()) {
            runEngine.execute(partition.partition(), read(batch.records(partition)));
        }
        acknowledgment.acknowledge();
    }

    private List<OrderCommand> read(List<ConsumerRecord<String, String>> messages) {
        return messages.stream().map(message -> codec.read(message.value())).toList();
    }
}
