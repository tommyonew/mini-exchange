package dev.miniexchange.adapter.out.event;

import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.application.port.out.PublishCommandsPort;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** Sends commands to the topic of section 5.3. The partition comes from the row and never from the key (trap T10). */
@Component
public class OrderCommandKafkaProducer implements PublishCommandsPort {

    private final KafkaTemplate<String, String> kafka;
    private final NewTopic orderCommandTopic;

    public OrderCommandKafkaProducer(KafkaTemplate<String, String> kafka, NewTopic orderCommandTopic,
            @Value("${spring.kafka.producer.properties.max.block.ms}") Duration longestSend,
            @Value("${spring.kafka.producer.properties.delivery.timeout.ms}") Duration longestDelivery) {
        this.kafka = kafka;
        this.orderCommandTopic = orderCommandTopic;
    }

    @Override
    public void publish(List<OutboxRow> rows) {
        rows.forEach(row -> kafka.send(orderCommandTopic.name(), row.partitionId(), row.key(), row.payload()));
        kafka.flush();
    }
}
