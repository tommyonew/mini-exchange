package dev.miniexchange.adapter.out.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.application.port.out.OutboxRow;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;

/** What the producer does when Kafka takes a message and then says nothing. */
@Timeout(10)
class OrderCommandKafkaProducerTest {

    private static final List<OutboxRow> ROWS =
            List.of(new OutboxRow(1, 0, "ALFA", "{}"), new OutboxRow(2, 1, "GAMA", "{}"));
    private static final List<OutboxRow> ONE_ROW = ROWS.subList(0, 1);
    private static final NewTopic TOPIC = new NewTopic("order-command", 4, (short) 1);

    /** The producer of the Kafka library for tests. It takes every message and confirms none by itself. */
    private final MockProducer<String, String> silentKafka =
            new MockProducer<>(false, new StringSerializer(), new StringSerializer());

    private final OrderCommandKafkaProducer producer = new OrderCommandKafkaProducer(
            template(silentKafka), TOPIC, Duration.ofMillis(30), Duration.ofMillis(50));

    @AfterEach
    void clearInterrupt() {
        Thread.interrupted();
    }

    /** The real client can stay silent for ever, because it lets no message expire before it has a producer id. */
    @Test
    void should_fail_when_kafka_says_nothing_until_the_limit() {
        assertThatThrownBy(() -> producer.publish(ROWS))
                .isInstanceOf(KafkaException.class).hasMessageContaining("did not confirm");

        assertThat(silentKafka.history()).hasSize(2);
    }

    @Test
    void should_stay_interrupted_when_the_service_stops_during_the_wait() {
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> producer.publish(ROWS))
                .isInstanceOf(KafkaException.class).hasCauseInstanceOf(InterruptedException.class);

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
    }

    /** Sending takes 400 milliseconds, and that is the whole limit. A confirmation after that comes too late. */
    @Test
    void should_not_wait_again_when_sending_used_up_the_limit() {
        Thread caller = Thread.currentThread();
        MockProducer<String, String> slowKafka =
                new MockProducer<>(false, new StringSerializer(), new StringSerializer()) {
                    @Override
                    public synchronized Future<RecordMetadata> send(
                            ProducerRecord<String, String> message, Callback callback) {
                        Future<RecordMetadata> confirmation = super.send(message, callback);
                        long end = System.nanoTime() + Duration.ofMillis(400).toNanos();
                        while (System.nanoTime() < end) {
                            Thread.onSpinWait();
                        }
                        confirmAsSoonAsItWaits(caller, this);
                        return confirmation;
                    }
                };
        OrderCommandKafkaProducer slowProducer = new OrderCommandKafkaProducer(
                template(slowKafka), TOPIC, Duration.ofMillis(200), Duration.ofMillis(200));

        assertThatThrownBy(() -> slowProducer.publish(ONE_ROW))
                .isInstanceOf(KafkaException.class).hasMessageContaining("did not confirm");
    }

    /** One setting is 0 and the other one a minute. The wait is long enough only when both of them count. */
    @ParameterizedTest
    @CsvSource({"0, 60000", "60000, 0"})
    void should_wait_as_long_as_both_settings_allow_when_kafka_is_slow(String maxBlock, String deliveryTimeout) {
        new ApplicationContextRunner()
                .withInitializer(context -> context.getBeanFactory()
                        .setConversionService(ApplicationConversionService.getSharedInstance()))
                .withPropertyValues("spring.kafka.producer.properties.max.block.ms=" + maxBlock,
                        "spring.kafka.producer.properties.delivery.timeout.ms=" + deliveryTimeout)
                .withBean(NewTopic.class, () -> TOPIC)
                .withBean(KafkaTemplate.class, () -> template(silentKafka))
                .withBean(OrderCommandKafkaProducer.class)
                .run(context -> {
                    OrderCommandKafkaProducer fromSettings = context.getBean(OrderCommandKafkaProducer.class);
                    confirmAsSoonAsItWaits(Thread.currentThread(), silentKafka);

                    assertThatCode(() -> fromSettings.publish(ONE_ROW)).doesNotThrowAnyException();
                });
    }

    private static KafkaTemplate<String, String> template(MockProducer<String, String> kafka) {
        return new KafkaTemplate<>(new MockProducerFactory<>(() -> kafka));
    }

    /** Looks at the thread and not at the time, so a slow computer changes nothing. */
    private static void confirmAsSoonAsItWaits(Thread caller, MockProducer<String, String> kafka) {
        CompletableFuture.runAsync(() -> await().atMost(Duration.ofSeconds(5))
                .pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(5))
                .until(() -> caller.getState() == Thread.State.TIMED_WAITING && kafka.completeNext()));
    }
}
