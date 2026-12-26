package dev.miniexchange.adapter.in.schedule;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;

/** The metric of section 5.4, read in the same way as the drills and the load test read it. */
class BacklogSchedulerIT extends IntegrationTest {

    @Autowired
    private BacklogScheduler scheduler;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private TestRestTemplate http;

    /** The third order comes after the count, so only a gauge that counts again would show 3. */
    @Test
    void should_show_the_last_count_when_somebody_reads_the_metric() {
        steps.deposit(7, "IDR", 1_000_000);
        steps.placeOrder("a-1", new OrderTerms(7, "ALFA", Side.BUY, 100, 10));
        steps.placeOrder("a-2", new OrderTerms(7, "KAPA", Side.BUY, 100, 10));

        scheduler.countBacklog();
        steps.placeOrder("a-3", new OrderTerms(7, "ALFA", Side.BUY, 100, 10));

        assertThat(backlogMetric()).contains("{\"statistic\":\"VALUE\",\"value\":2.0}");
    }

    /** Micrometer holds the object of a gauge only weakly. Without another holder, the value becomes NaN. */
    @Test
    void should_still_show_the_last_count_when_the_garbage_was_collected() {
        steps.deposit(7, "IDR", 1_000_000);
        steps.placeOrder("a-1", new OrderTerms(7, "ALFA", Side.BUY, 100, 10));
        scheduler.countBacklog();

        System.gc();

        assertThat(backlogMetric()).contains("{\"statistic\":\"VALUE\",\"value\":1.0}");
    }

    private String backlogMetric() {
        return http.getForObject("/actuator/metrics/exchange.backlog", String.class);
    }
}
