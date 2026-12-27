package dev.miniexchange.infrastructure.config;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Section 5.5: a consumer that Kafka has shut out leaves nothing behind, however often that happens. */
class ConsumerEndGuardTest extends ListenerWithFakeKafka {

    /** The Kafka client forgets this thread when Kafka has refused a heartbeat. So closing the client is not enough. */
    @Test
    void should_end_the_heartbeat_thread_when_a_consumer_has_left_it_behind() {
        startListener();
        Thread heartbeat = kafka.lastFour().get(1).startsAHeartbeatThread();

        shutOut(kafka.lastFour().get(1));

        await().atMost(HANG_LIMIT).until(() -> !heartbeat.isAlive());
    }

    /** The integration tests run several services in one JVM. */
    @Test
    void should_not_end_the_heartbeat_thread_when_it_belongs_to_another_service() {
        startListener();
        Thread heartbeat = FakeKafka.startHeartbeatThread();
        try {
            shutOut(kafka.lastFour().get(1));

            await().during(Duration.ofSeconds(1)).atMost(HANG_LIMIT).until(heartbeat::isAlive);
        } finally {
            heartbeat.interrupt();
        }
    }
}
