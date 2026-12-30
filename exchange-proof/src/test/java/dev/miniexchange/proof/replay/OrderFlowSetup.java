package dev.miniexchange.proof.replay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.BalanceResponse;
import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.support.IntegrationTest;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

/**
 * The exchange as it runs in production: the timers and the consumer work by themselves. Only between two tests they
 * stand still, while the base class empties the tables. After the class, its service is closed. So its timers and its
 * consumer never touch the data of another class.
 *
 * <p>The clock stands still until a test moves it. So the sweeper runs, but no command gets old enough for it. This is
 * wanted: without a crash no command may get lost. A lost one stays pending, and awaitDrained fails.
 */
@TestPropertySource(properties = {
    "exchange.relay.tick=10ms", "exchange.sweeper.tick=1s", "exchange.backlog.tick=1s"})
@DirtiesContext
abstract class OrderFlowSetup extends IntegrationTest {

    /** Only stops a test that hangs. The disk of a Docker VM can stand still for many seconds. */
    static final Duration HANG_LIMIT = Duration.ofSeconds(60);

    private static final OrderCommand UNKNOWN_ORDER =
            new OrderCommand.Place("PLACE:0", 0, new OrderTerms(8, "ALFA", Side.SELL, 9_000, 100));

    @Autowired
    ThreadPoolTaskScheduler timers;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private RunEngineUseCase runEngine;

    @Autowired
    private TestRestTemplate http;

    /** The first reset comes after this. The relay may have sent commands of an earlier class until now. */
    @BeforeAll
    static void waitForTheFirstTest(@Autowired ThreadPoolTaskScheduler timers) throws InterruptedException {
        pause(timers);
    }

    /** A batch that fails leaves no engine behind. So the engines of the last test cannot go on with this one. */
    @BeforeEach
    void startTheExchange() {
        IntStream.range(0, 4).forEach(partition ->
                assertThatThrownBy(() -> runEngine.execute(partition, List.of(UNKNOWN_ORDER))));
        timers.start();
        consumer().start();
        await().atMost(HANG_LIMIT).untilAsserted(() -> assertThat(consumer().getContainers())
                .as("each thread has one partition").hasSize(4)
                .allSatisfy(thread -> assertThat(thread.getAssignedPartitions()).hasSize(1)));
    }

    @AfterEach
    void stopTheExchange() throws InterruptedException {
        consumer().stop();
        pause(timers);
    }

    /** Returns when no timer is at work any more. */
    static void pause(ThreadPoolTaskScheduler timers) throws InterruptedException {
        CountDownLatch idle = new CountDownLatch(1);
        timers.stop(idle::countDown);
        assertThat(idle.await(60, TimeUnit.SECONDS)).as("every timer has ended its run").isTrue();
    }

    /** Drained means that no command of a live order waits for the engine. */
    void awaitDrained() {
        await("no command is pending").atMost(HANG_LIMIT)
                .until(() -> Database.read(jdbc.getDataSource()).pendingCommands() == 0);
    }

    void deposit(DepositRequest deposit) {
        assertThat(http.postForEntity("/internal/api/v1/deposits", deposit, String.class).getStatusCode())
                .isEqualTo(HttpStatus.CREATED);
    }

    /** Returns the id of the new order. */
    long place(PlaceOrderRequest order) {
        ResponseEntity<OrderResponse> reply = http.postForEntity("/api/v1/orders", order, OrderResponse.class);
        assertThat(reply.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return reply.getBody().orderId();
    }

    OrderResponse order(long orderId) {
        return http.getForObject("/api/v1/orders/" + orderId, OrderResponse.class);
    }

    BalanceResponse[] balances(long accountId) {
        return http.getForObject("/api/v1/accounts/" + accountId + "/balances", BalanceResponse[].class);
    }

    private ConcurrentMessageListenerContainer<?, ?> consumer() {
        return (ConcurrentMessageListenerContainer<?, ?>) listeners.getListenerContainers().iterator().next();
    }
}
