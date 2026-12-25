package dev.miniexchange.infrastructure.config;

import dev.miniexchange.application.service.ExchangeSettings;
import java.time.Clock;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
public class ExchangeConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    ExchangeSettings exchangeSettings(@Value("${exchange.relay.batch-size}") int relayBatchSize,
                                      @Value("${exchange.sweeper.cut-off}") Duration sweeperCutOff,
                                      @Value("${exchange.backlog.limit}") int backlogLimit) {
        return new ExchangeSettings(relayBatchSize, sweeperCutOff, backlogLimit);
    }
}
