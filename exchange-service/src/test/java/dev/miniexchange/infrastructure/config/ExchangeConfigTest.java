package dev.miniexchange.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.application.service.ExchangeSettings;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.scheduling.annotation.Scheduled;

/** Starts only ExchangeConfig with the real application.yaml. It needs no database and no Kafka. */
@SpringBootTest(classes = {ExchangeConfig.class, ExchangeConfigTest.Timer.class}, webEnvironment = WebEnvironment.NONE)
class ExchangeConfigTest {

    @Autowired
    private Clock clock;

    @Autowired
    private ExchangeSettings settings;

    @Autowired
    private Timer timer;

    @Value("${spring.kafka.consumer.max-poll-records:0}")
    private int maxPollRecords;

    @Test
    void should_give_the_system_clock_in_utc_when_service_runs() {
        assertThat(clock).isEqualTo(Clock.systemUTC());
    }

    @Test
    void should_fill_settings_from_yaml_when_nothing_is_overridden() {
        assertThat(settings).isEqualTo(new ExchangeSettings(500, Duration.ofMinutes(5), 20_000));
    }

    @Test
    void should_poll_one_record_when_engine_batch_size_is_the_start_value() {
        assertThat(maxPollRecords).isEqualTo(1);
    }

    @Test
    void should_run_timers_when_a_bean_has_a_schedule() {
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(timer.runs).hasPositiveValue());
    }

    static class Timer {

        private final AtomicInteger runs = new AtomicInteger();

        @Scheduled(fixedDelay = 10)
        void tick() {
            runs.incrementAndGet();
        }
    }
}
