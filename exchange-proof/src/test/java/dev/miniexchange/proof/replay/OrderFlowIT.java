package dev.miniexchange.proof.replay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.BalanceResponse;
import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.audit.AuditRunner;
import dev.miniexchange.proof.drill.ClientJournal;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.JournalCheck;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import dev.miniexchange.proof.drill.OrderGenerator;
import dev.miniexchange.proof.drill.TrafficClient;
import dev.miniexchange.proof.replay.ReplayCheck.Difference;
import java.net.URI;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** The way of an order through the whole service, from the HTTP request to the ledger. Then the proofs of section 6. */
@Timeout(300)
class OrderFlowIT extends OrderFlowSetup {

    private static final long ALICE = 7;
    private static final long BOB = 8;

    /** How many orders the random traffic must get confirmed. */
    private static final int ORDERS = 2_000;

    private final ClientJournal journal = new ClientJournal();

    @LocalServerPort
    private int port;

    private AuditRunner audit;
    private JournalCheck journalCheck;
    private ReplayCheck replay;
    private long sell;
    private long buy;

    @BeforeEach
    void prepareTheChecks() {
        audit = new AuditRunner(jdbc, new JdbcTransactionManager(jdbc.getDataSource()));
        journalCheck = new JournalCheck(journal, () -> Database.read(jdbc.getDataSource()));
        replay = new ReplayCheck(jdbc.getDataSource());
    }

    /** The numbers of section 3.5. The engine starts to count at 1, so the buy order has the number 2. */
    @Test
    void should_settle_the_worked_example_over_http() {
        settleTheWorkedExample();

        assertThat(rows("txn_ref, account_id, asset, bucket, amount", "ledger_entry")).containsExactlyInAnyOrder(
                "DEPOSIT:bob 0 ALFA AVAILABLE -100", "DEPOSIT:bob 8 ALFA AVAILABLE 100",
                "DEPOSIT:alice 0 IDR AVAILABLE -1000000", "DEPOSIT:alice 7 IDR AVAILABLE 1000000",
                "HOLD:" + sell + " 8 ALFA AVAILABLE -100", "HOLD:" + sell + " 8 ALFA HELD 100",
                "HOLD:" + buy + " 7 IDR AVAILABLE -910000", "HOLD:" + buy + " 7 IDR HELD 910000",
                "TRADE:0:2:1 7 IDR HELD -910000", "TRADE:0:2:1 8 IDR AVAILABLE 900000",
                "TRADE:0:2:1 8 ALFA HELD -100", "TRADE:0:2:1 7 ALFA AVAILABLE 100",
                "TRADE:0:2:1 7 IDR AVAILABLE 10000");
        assertThat(balances(ALICE)).containsExactlyInAnyOrder(
                new BalanceResponse("IDR", 100_000, 0), new BalanceResponse("ALFA", 100, 0));
        assertThat(balances(BOB)).containsExactlyInAnyOrder(
                new BalanceResponse("IDR", 900_000, 0), new BalanceResponse("ALFA", 0, 0));
        assertThat(List.of(order(sell), order(buy))).extracting(OrderResponse::status).containsOnly("FILLED");
        assertThat(List.of(order(sell), order(buy))).extracting(OrderResponse::filledQuantity).containsOnly(100L);
    }

    /** The seeds are the numbers of the runs. So the name of a failed run shows its seed, whatever went wrong. */
    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void should_pass_audit_journal_and_replay_after_2000_random_orders(long seed) throws Exception {
        openAccounts();

        try (TrafficClient ignored = startTraffic(seed)) {
            await("orders of seed " + seed).atMost(Duration.ofSeconds(120)).until(() -> confirmedOrders() >= ORDERS);
        }
        awaitDrained();

        // One failure shows what all three say. Which of them stay silent helps to find the error.
        assertSoftly(all -> {
            all.assertThat(audit.audit()).as("audit, seed %d", seed).isEmpty();
            all.assertThat(journalCheck.checkAfterDraining()).as("journal, seed %d", seed).isEmpty();
            all.assertThat(replay.replay()).as("replay, seed %d", seed).isEmpty();
        });
        assertThatMuchHappened(seed);
    }

    /** Nothing holds the traffic back, so batches commit between the queries of an audit. */
    @Test
    void should_stay_clean_when_audit_runs_during_traffic() throws Exception {
        openAccounts();

        int auditsDuringTrades = 0;
        try (TrafficClient ignored = startTraffic(23)) {
            while (confirmedOrders() < ORDERS) {
                long trades = count("trade");
                assertThat(audit.audit()).as("audit after %d trades of seed 23", trades).isEmpty();
                auditsDuringTrades += count("trade") > trades ? 1 : 0;
            }
        }

        assertThat(auditsDuringTrades).as("audits during which the engine traded").isGreaterThanOrEqualTo(10);
    }

    /** The relay has marked the command as sent, but it is not in Kafka. The cut-off of the sweeper is 5 minutes. */
    @Test
    void should_process_a_lost_command_when_the_clock_has_passed_the_cut_off() throws Exception {
        deposit(new DepositRequest("bob", BOB, "ALFA", 100L));
        pause(timers);
        sell = place(new PlaceOrderRequest(BOB, "b-1", "ALFA", OrderSide.SELL, 9_000L, 100L));
        jdbc.update("UPDATE outbox SET published_at = ?", Timestamp.from(clock.instant()));
        timers.start();

        clock.set(clock.instant().plus(Duration.ofMinutes(6)));
        awaitDrained();

        assertThat(order(sell).status()).isEqualTo("OPEN");
    }

    /** The planted error is a price that is one rupiah too high. The buyer still pays less than the limit. */
    @Test
    void should_report_a_difference_when_a_trade_was_changed() {
        settleTheWorkedExample();
        assertThat(replay.replay()).as("before the change").isEmpty();

        changeWithoutTriggers("UPDATE trade SET price = 9001");

        String trade = "Trade[partitionId=0, seq=2, fillNo=1, symbol=ALFA, makerOrderId=" + sell + ", takerOrderId="
                + buy + ", price=%d, quantity=100]";
        assertThat(replay.replay())
                .containsExactly(new Difference("trade 0:2:1", trade.formatted(9_000), trade.formatted(9_001)));
    }

    /** Section 3.5: Bob sells to Alice. */
    private void settleTheWorkedExample() {
        deposit(new DepositRequest("bob", BOB, "ALFA", 100L));
        deposit(new DepositRequest("alice", ALICE, "IDR", 1_000_000L));
        sell = place(new PlaceOrderRequest(BOB, "b-1", "ALFA", OrderSide.SELL, 9_000L, 100L));
        buy = place(new PlaceOrderRequest(ALICE, "a-1", "ALFA", OrderSide.BUY, 9_100L, 100L));
        awaitDrained();
    }

    private void openAccounts() {
        OrderGenerator.deposits().forEach(this::deposit);
    }

    private TrafficClient startTraffic(long seed) {
        TrafficClient client = new TrafficClient(() -> URI.create("http://127.0.0.1:" + port), journal, HANG_LIMIT,
                Duration.ofMillis(100));
        client.start(IntStream.range(0, 8).mapToObj(number -> new OrderGenerator(seed, number)).toList());
        return client;
    }

    /** A repeat of an order gets the same id, so it counts once. */
    private long confirmedOrders() {
        return journal.exchanges().stream()
                .filter(exchange -> exchange.request() instanceof Place).flatMap(exchange -> exchange.reply().stream())
                .filter(Stored.class::isInstance).map(reply -> ((Stored) reply).order().orderId()).distinct().count();
    }

    /** An exchange in which nothing happens passes every check. */
    private void assertThatMuchHappened(long seed) {
        assertThat(confirmedOrders()).as("confirmed orders, seed %d", seed).isGreaterThanOrEqualTo(ORDERS);
        // Far below the normal 1,300. When Kafka stands still for some seconds, the clients go on until the accounts
        // have no free money. Then correct code makes only about 800 trades.
        assertThat(count("trade")).as("trades, seed %d", seed).isGreaterThanOrEqualTo(500);
        assertThat(count("orders WHERE filled_quantity BETWEEN 1 AND quantity - 1"))
                .as("partly filled orders, seed %d", seed).isGreaterThanOrEqualTo(40);
        assertThat(count("orders JOIN processed_event ON event_id = 'CANCEL:' || id WHERE status = 'CANCELLED'"))
                .as("orders with a cancel that worked, seed %d", seed).isGreaterThanOrEqualTo(50);
    }

    private long count(String from) {
        return jdbc.queryForObject("SELECT count(*) FROM " + from, Long.class);
    }

    private void changeWithoutTriggers(String sql) {
        new TransactionTemplate(new JdbcTransactionManager(jdbc.getDataSource())).executeWithoutResult(open -> {
            jdbc.execute("SET LOCAL session_replication_role = replica");
            assertThat(jdbc.update(sql)).as("rows changed by %s", sql).isEqualTo(1);
        });
    }

    private List<String> rows(String columns, String from) {
        return jdbc.queryForList("SELECT concat_ws(' ', " + columns + ") FROM " + from, String.class);
    }
}
