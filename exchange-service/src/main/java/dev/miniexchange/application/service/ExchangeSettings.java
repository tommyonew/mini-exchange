package dev.miniexchange.application.service;

import java.time.Duration;

public record ExchangeSettings(int relayBatchSize, Duration sweeperCutOff, int backlogLimit) {
}
