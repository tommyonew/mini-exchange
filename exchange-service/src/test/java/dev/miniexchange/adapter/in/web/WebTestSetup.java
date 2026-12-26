package dev.miniexchange.adapter.in.web;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

/** The parts of the service that WebMvcTest does not load by itself. */
@TestConfiguration
@Import(ExchangeWebMapperImpl.class)
class WebTestSetup {

    /** It has nanoseconds, as the clock of some systems. The replies show microseconds. */
    @Bean
    Clock clock() {
        return Clock.fixed(Instant.parse("2026-12-25T03:00:00.123456789Z"), ZoneOffset.UTC);
    }
}
