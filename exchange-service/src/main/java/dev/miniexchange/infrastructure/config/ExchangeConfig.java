package dev.miniexchange.infrastructure.config;

import dev.miniexchange.application.service.ExchangeSettings;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ExchangeConfig {

    @Bean
    Clock clock() {
        return Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
    }

    @Bean
    ExchangeSettings exchangeSettings() {
        return new ExchangeSettings(0, Duration.ZERO, 0);
    }
}
