package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.application.port.in.ClaimPartitionUseCase;
import dev.miniexchange.application.port.in.RunEngineUseCase;
import dev.miniexchange.application.port.in.SettleBatchUseCase;
import dev.miniexchange.application.service.RunEngineService;
import dev.miniexchange.domain.matching.OrderCommand;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import dev.miniexchange.support.ExchangeSteps;
import dev.miniexchange.support.IntegrationTest;
import java.util.List;
import java.util.stream.Stream;
import org.aspectj.lang.annotation.Aspect;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * ExchangeApplication scans dev.miniexchange, so it would also find a component of this module. The crash settings are
 * here, because without them the aspect is missing anyway.
 */
@TestPropertySource(properties = {"drill.crash.point=K2", "drill.crash.calls=1"})
@DirtiesContext
class CrashAspectIT extends IntegrationTest {

    private static final OrderTerms SELL = new OrderTerms(1, "ALFA", Side.SELL, 9100, 100);
    private static final OrderTerms BUY = new OrderTerms(2, "ALFA", Side.BUY, 9100, 40);

    @Autowired
    private ApplicationContext service;

    @Autowired
    private ExchangeSteps steps;

    @Autowired
    private ClaimPartitionUseCase claimPartition;

    @Autowired
    private SettleBatchUseCase settleBatch;

    @Autowired
    private TransactionTemplate transaction;

    @Test
    void should_not_be_in_the_normal_service_when_the_crash_settings_are_there() {
        assertThat(service.getBeanNamesForAnnotation(Aspect.class)).isEmpty();
        assertThat(Stream.of(service.getBeanDefinitionNames()).map(service::getType).map(String::valueOf))
                .anyMatch(type -> type.contains("dev.miniexchange.adapter.out.persistence.LedgerJdbcRepository"))
                .noneMatch(type -> type.contains("dev.miniexchange.proof"));
    }

    /** The rows of the intake transaction. The first order has committed before, so it is not open. */
    @Test
    void should_find_only_the_rows_of_the_open_transaction_when_an_order_is_placed() {
        placeSell();
        steps.deposit(2, "IDR", 1_000_000);

        List<String> open = transaction.execute(running -> {
            steps.placeOrder("buy", BUY);
            return CrashAspect.findOpenRows(jdbc);
        });

        long buy = jdbc.queryForObject("SELECT id FROM orders WHERE client_order_id = 'buy'", Long.class);
        assertThat(open).containsExactlyInAnyOrder("order " + buy + " ACCEPTED 0", "ledger HOLD:" + buy,
                "command PLACE:" + buy + " unsent");
        assertThat(CrashAspect.findOpenRows(jdbc)).isEmpty();
    }

    /** The rows of the engine transaction. The holds and the commands are committed before, so they are not open. */
    @Test
    void should_find_only_the_rows_of_the_open_transaction_when_a_batch_is_settled() {
        long sell = placeSell();
        steps.deposit(2, "IDR", 1_000_000);
        long buy = steps.placeOrder("buy", BUY).order().orderId();
        RunEngineUseCase engine = new RunEngineService(claimPartition, settleBatch, clock);

        List<String> open = transaction.execute(running -> {
            engine.execute(0, List.of(new OrderCommand.Place("PLACE:" + sell, sell, SELL),
                    new OrderCommand.Place("PLACE:" + buy, buy, BUY)));
            return CrashAspect.findOpenRows(jdbc);
        });

        assertThat(open).containsExactlyInAnyOrder("PLACE:" + sell + " as number 1 of partition 0",
                "PLACE:" + buy + " as number 2 of partition 0", "order " + sell + " PARTIALLY_FILLED 40",
                "order " + buy + " FILLED 40", "trade 0:2:1", "ledger TRADE:0:2:1", "partition 0 at 2 in epoch 1");
    }

    private long placeSell() {
        steps.deposit(1, "ALFA", 100);
        return steps.placeOrder("sell", SELL).order().orderId();
    }
}
