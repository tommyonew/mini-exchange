package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpHandler;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Reads the counter of the duplicates, as K6 does. The new batch with the three duplicates has committed already. */
class LateNumberTest {

    private static final Duration LIMIT = Duration.ofSeconds(60);

    @Test
    void should_give_the_new_number_when_the_counter_goes_up_a_moment_after_the_commit() throws Exception {
        try (FakeService service = new FakeService(counter(0), counter(0), counter(3))) {
            assertThat(awaitThreeDuplicates(service, LIMIT)).isEqualTo(3);
        }
    }

    /** The drill writes it into its red line. An error would end the round without the other checks. */
    @Test
    void should_give_the_last_number_when_the_counter_never_goes_up_enough() throws Exception {
        try (FakeService service = new FakeService(counter(0), counter(2))) {
            assertThat(awaitThreeDuplicates(service, Duration.ofSeconds(1))).isEqualTo(2);
        }
    }

    private static double awaitThreeDuplicates(FakeService service, Duration limit) throws Exception {
        return LateNumber.await(3, limit,
                () -> CrashProofs.readCounter(service.address(), "exchange.commands?tag=result:duplicate"));
    }

    private static HttpHandler counter(int value) {
        return exchange -> {
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            FakeService.answer(200, """
                    {"name": "exchange.commands", "measurements": [{"statistic": "COUNT", "value": %d.0}]}
                    """.formatted(value)).handle(exchange);
        };
    }
}
