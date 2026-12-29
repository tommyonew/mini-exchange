package dev.miniexchange.adapter.in.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberToRemove;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/** Section 5.5: the health check of the running service, from the stop until all four consumers are back. */
class OrderConsumersHealthIT extends ConsumerIntegrationTest {

    @Autowired
    private ThreadPoolTaskScheduler scheduler;

    /** The planned start waits for a thread of the scheduler. So the consumers are away until the test ends this. */
    @Test
    void should_answer_the_health_check_with_503_until_the_consumers_are_back() {
        startListener();
        assertThatTheHealthCheckSays(HttpStatus.OK, "UP");
        CountDownLatch endOfTheWait = new CountDownLatch(1);
        try {
            IntStream.range(0, 3).forEach(thread -> scheduler.execute(() -> awaitEnd(endOfTheWait)));
            shutOut("exchange-1-1");
            assertThatTheHealthCheckSays(HttpStatus.SERVICE_UNAVAILABLE, "DOWN");
        } finally {
            endOfTheWait.countDown();
        }

        awaitAllPartitions();

        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThatTheHealthCheckSays(HttpStatus.OK, "UP"));
    }

    /** The fifth consumer has the first name in the alphabet. So Kafka gives nothing to the last one of the service. */
    @Test
    void should_say_up_when_kafka_has_no_partition_for_a_consumer_that_is_back() throws Exception {
        startListener();
        try (KafkaConsumer<String, String> fifth = join("a-fifth-consumer")) {
            await().atMost(HANG_LIMIT).pollInSameThread().untilAsserted(() -> {
                fifth.poll(Duration.ofMillis(100));
                assertThat(partitionsOfEachConsumer()).containsExactly(1, 1, 1, 0);
            });
            shutOut("exchange-1-1");

            await().atMost(HANG_LIMIT).untilAsserted(() -> assertThatTheHealthCheckSays(HttpStatus.OK, "UP"));

            assertThat(partitionsOfEachConsumer()).containsExactly(1, 1, 1, 0);
        } finally {
            removeFromTheGroup("a-fifth-consumer");
        }
    }

    private List<Integer> partitionsOfEachConsumer() {
        return listener().getContainers().stream().map(consumer -> consumer.getAssignedPartitions().size()).toList();
    }

    /** Kafka waits 10 seconds for a consumer with a fixed name that has left. The next test needs its partition. */
    private void removeFromTheGroup(String name) throws ExecutionException, InterruptedException {
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            admin.removeMembersFromConsumerGroup("exchange-engine",
                    new RemoveMembersFromConsumerGroupOptions(List.of(new MemberToRemove(name)))).all().get();
        }
    }
}
