package dev.miniexchange.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** The parts of the service that WebMvcTest does not load by itself. */
@TestConfiguration
@Import(ExchangeWebMapperImpl.class)
class WebTestSetup {

    /** It has nanoseconds, as the clock of some systems. The replies show microseconds. */
    @Bean
    Clock clock() {
        return Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);
    }

    /** The body has these three fields and no other. */
    static void assertError(MvcTestResult reply, int status, String code, String message) {
        assertThat(reply).hasStatus(status).hasContentType(APPLICATION_JSON).bodyJson().isStrictlyEqualTo("""
                { "code": "%s", "message": "%s", "timestamp": "2026-12-25T03:00:00.123456Z" }"""
                .formatted(code, message));
    }
}
