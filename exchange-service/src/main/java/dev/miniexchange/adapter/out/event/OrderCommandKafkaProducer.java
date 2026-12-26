package dev.miniexchange.adapter.out.event;

import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.application.port.out.PublishCommandsPort;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** Sends commands to the topic of section 5.3. The partition comes from the row and never from the key (trap T10). */
@Component
@RequiredArgsConstructor
public class OrderCommandKafkaProducer implements PublishCommandsPort {

    private final KafkaTemplate<String, String> kafka;
    private final NewTopic orderCommandTopic;

    @Override
    public void publish(List<OutboxRow> rows) {
        rows.forEach(row -> kafka.send(orderCommandTopic.name(), row.partitionId(), row.key(), row.payload()));
        kafka.flush();
    }
}
