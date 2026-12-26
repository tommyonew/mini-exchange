package dev.miniexchange.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;

import dev.miniexchange.application.port.in.RelayOutboxUseCase;
import dev.miniexchange.application.port.out.RelayOutboxPort;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** Section 4.6: the relay takes the lock first and reads after that. */
class RelayOutboxLockIT extends IntegrationTest {

    private static final TopicPartition ALFA = new TopicPartition("order-command", 0);

    @Autowired
    private RelayOutboxUseCase relay;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private ConsumerFactory<String, String> consumers;

    @Autowired
    private KafkaTemplate<String, String> kafka;

    @MockitoSpyBean
    private RelayOutboxPort outbox;

    /** A new producer asks Kafka for the topic first. On a busy computer, that can take longer than the relay waits. */
    @BeforeEach
    void waitUntilTheProducerKnowsTheTopic() {
        await().atMost(Duration.ofSeconds(30)).ignoreExceptions()
                .until(() -> kafka.partitionsFor("order-command").size() == 4);
    }

    /**
     * The other relay makes a whole run right after this one has read the row. Without the lock, it would send the row
     * and mark it, and then this relay would send the same row again.
     */
    @Test
    void should_send_a_row_once_when_another_relay_starts_after_the_read() {
        steps.deposit(7, "IDR", 1_000_000);
        steps.placeOrder("a-1", new OrderTerms(7, "ALFA", Side.BUY, 100, 10));
        List<Integer> sentByTheOther = new ArrayList<>();
        doAnswer(read -> {
            Object rows = read.callRealMethod();
            doCallRealMethod().when(outbox).findUnpublished(anyInt());
            sentByTheOther.add(
                    CompletableFuture.supplyAsync(relay::execute).orTimeout(10, TimeUnit.SECONDS).join());
            return rows;
        }).when(outbox).findUnpublished(anyInt());

        assertThat(relay.execute()).isEqualTo(1);

        assertThat(messages()).isEqualTo(1);
        assertThat(sentByTheOther).containsExactly(0);
    }

    private long messages() {
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            return consumer.endOffsets(List.of(ALFA)).get(ALFA) - consumer.beginningOffsets(List.of(ALFA)).get(ALFA);
        }
    }
}
