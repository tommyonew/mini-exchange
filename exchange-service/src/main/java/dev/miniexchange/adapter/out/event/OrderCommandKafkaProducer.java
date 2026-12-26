package dev.miniexchange.adapter.out.event;

import dev.miniexchange.application.port.out.OutboxRow;
import dev.miniexchange.application.port.out.PublishCommandsPort;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
public class OrderCommandKafkaProducer implements PublishCommandsPort {

    @Override
    public void publish(List<OutboxRow> rows) {
    }
}
