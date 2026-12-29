package dev.miniexchange.proof.drill;

import static java.util.concurrent.CompletableFuture.delayedExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Cancel;
import dev.miniexchange.proof.drill.ClientJournal.Exchange;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a round reports when it goes wrong. An exchange that is empty or dead passes every check of section 6. */
@Timeout(300)
class DrillRoundDrill extends DrillSetup {

    /** Most of these rounds are red on purpose. So they are not among the reports of the drills. */
    static final Path REPORTS = Path.of("target", "drill-self-test");
    private static final Duration LIMIT = Duration.ofSeconds(60);
    static final String ENGINE_OFF = "--spring.kafka.listener.auto-startup=false";

    DrillRoundDrill() {
        super(REPORTS);
    }

    @Test
    void should_be_red_when_nothing_happened() throws Exception {
        DrillRound played = play("nothing", 1, round -> {
            round.startService();
            round.continueTraffic();
        });

        assertThat(played.problems()).containsExactlyInAnyOrder("confirmed orders: 0, needed: 100",
                "trades: 0, needed: 50", "cancels that worked: 0, needed: 5");
    }

    /** A drill whose JVM is killed leaves this report. */
    @Test
    void should_have_a_red_report_as_soon_as_the_round_begins() throws Exception {
        try (DrillRound round = new DrillRound(REPORTS, "begun", 7, infrastructure)) {
            assertThat(round.folder().resolve("report.txt")).content().startsWith("RED  begun, seed 7, not finished");
        }
    }

    /** Without its late proof, a drill could be green and say nothing about its failure. */
    @Test
    void should_be_red_when_a_proof_after_draining_does_not_hold() throws Exception {
        DrillRound played = play("unproved", 16, round -> {
            round.startService();
            round.continueTraffic();
            round.proveAfterDraining(() -> round.prove(false, "planted"));
        });

        assertThat(played.problems()).contains("planted");
        assertThat(lastReport("unproved")).startsWith("RED").contains("RED  planted");
    }

    /** After a 500, nobody knows what is stored, section 5.2. */
    @Test
    void should_send_a_deposit_again_when_the_service_had_an_error() throws Exception {
        play("deposits", 11, round -> {
            round.startService().awaitReady();
            jdbc.execute("ALTER TABLE deposit RENAME TO hidden");
            CompletableFuture<Void> back = CompletableFuture.runAsync(() ->
                    jdbc.execute("ALTER TABLE hidden RENAME TO deposit"), delayedExecutor(1, TimeUnit.SECONDS));

            assertThatCode(round::startTraffic).doesNotThrowAnyException();

            back.join();
            assertThat(count("SELECT count(*) FROM deposit")).isEqualTo(180);
        });
    }

    /** The engine is off, so all commands still wait when the service dies. */
    @Test
    void should_be_red_and_keep_the_evidence_when_the_service_stays_dead() throws Exception {
        DrillRound played = play("dead", 2, round -> {
            ServiceProcess service = round.startService(ENGINE_OFF);
            round.startTraffic();
            await("orders").atMost(LIMIT).until(() -> count("SELECT count(*) FROM orders") >= 100);
            service.close();
        });

        assertThat(played.problems()).anyMatch(problem -> problem.matches("pending commands .*: [1-9]\\d*"))
                .anyMatch(problem -> problem.contains("exit code 137"));
        assertThat(played.folder().resolve("report.txt")).content().startsWith("RED")
                .contains("audit: []", "replay: []", "left out: C4 and C5, ").containsPattern("replies: .*stored=\\d+");
        assertThat(played.folder().resolve("journal.txt")).content().contains("Stored[");
        assertThat(played.folder().resolve("tables.sql")).content().contains("COPY public.orders ");
    }

    /**
     * The data is changed for one check after the other, and changed back. So each problem comes from one check. The
     * last change is a cancel that the client was told about and that the exchange has lost. It stays for the end.
     */
    @Test
    void should_be_red_and_show_the_finding_when_a_single_check_finds_something() throws Exception {
        DrillRound played = play("findings", 6, round -> {
            round.startService();
            round.startTraffic();
            round.awaitEnoughTraffic();
            round.check();
            assertThat(round.problems()).as("before the changes").isEmpty();

            String cash = " WHERE account_id = 7 AND asset = 'IDR'";
            checkBetween(round, "UPDATE balance SET available = available + 1" + cash,
                    "UPDATE balance SET available = available - 1" + cash);
            Exchange live = findConfirmedLiveOrder(round.journal());
            String order = " WHERE id = " + idOf(live);
            checkBetween(round, "UPDATE orders SET client_order_id = 'lost-' || client_order_id" + order,
                    "UPDATE orders SET client_order_id = replace(client_order_id, 'lost-', '')" + order);
            String command = " WHERE event_id = 'PLACE:" + idOf(live) + "'";
            checkBetween(round, "UPDATE outbox SET message_key = 'lost-' || message_key" + command,
                    "UPDATE outbox SET message_key = replace(message_key, 'lost-', '')" + command);
            Cancel lost = new Cancel(live.request().order(), idOf(live));
            round.journal().write(round.journal().write(lost), live.reply().orElseThrow());
        });

        assertThat(played.problems()).satisfiesExactly(
                problem -> assertThat(problem).isEqualTo("audit: [AuditFinding[queryId=I2, detail=7 IDR]]"),
                problem -> assertThat(problem).startsWith("journal: [Finding[check=C1, ").contains("Id=lost-"),
                problem -> assertThat(problem).startsWith("replay: [Difference[subject=command PLACE:")
                        .contains("key=lost-"),
                problem -> assertThat(problem).startsWith("journal: [Finding[check=C4, "));
        assertThat(played.folder().resolve("report.txt")).content().startsWith("RED").contains(played.problems());
    }

    /** Not every stored order will do. At the end of the traffic, a client can have an order without a reply. */
    private Exchange findConfirmedLiveOrder(ClientJournal journal) {
        List<Long> live = jdbc.queryForList("SELECT id FROM orders WHERE status = 'OPEN'", Long.class);
        return journal.exchanges().stream().filter(exchange -> exchange.reply().orElseThrow() instanceof Stored
                && live.contains(idOf(exchange))).findFirst().orElseThrow();
    }

    private static long idOf(Exchange confirmed) {
        return ((Stored) confirmed.reply().orElseThrow()).order().orderId();
    }

    private void checkBetween(DrillRound round, String change, String back) throws Exception {
        assertThat(jdbc.update(change)).isEqualTo(1);
        round.check();
        assertThat(jdbc.update(back)).isEqualTo(1);
    }

    /**
     * The first service only sends, its engine is off. Only the sweeper can send these commands again. With its normal
     * cut-off of 5 minutes, the round is red.
     */
    @Test
    void should_drain_when_kafka_has_lost_the_messages() throws Exception {
        List<Long> sentAgain = new ArrayList<>();
        DrillRound played = play("lost", 3, round -> {
            ServiceProcess first = round.startService(ENGINE_OFF);
            round.startTraffic();
            await("messages that no engine has processed").atMost(LIMIT).until(() -> count("""
                    SELECT count(*) FROM outbox x WHERE published_at IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id)
                    """) >= 100);
            first.close();
            infrastructure.deleteMessages();
            ServiceProcess next = round.startService();
            round.awaitEnoughTraffic();
            round.proveAfterDraining(() -> {
                long counted = LateNumber.await(100, LIMIT,
                        () -> (long) CrashProofs.readCounter(next.address(), "exchange.sweeper.reopened"));
                sentAgain.addAll(List.of(LateNumber.await(counted, LIMIT, next::commandsSentAgain), counted));
            });
        });

        assertThat(played.problems()).isEmpty();
        assertThat(sentAgain).as("from the log, and from the counter").hasSize(2).allMatch(number -> number >= 100);
        assertThat(sentAgain.get(0)).isEqualTo(sentAgain.get(1));
        assertThat(summary.lines()).contains("lost: rounds 1, red 0, seeds of the red rounds []");
        assertThat(lastReport("lost"))
                .containsPattern("service-2.log, commands sent again by its sweeper: [1-9]\\d\\d");
    }

    /** With the ids of the first clients, all orders after the pause would be repeats, and nothing new would happen. */
    @Test
    void should_send_other_orders_when_the_traffic_goes_on_after_a_pause() throws Exception {
        play("paused", 14, round -> {
            ServiceProcess service = round.startService();
            round.startTraffic();
            round.awaitEnoughTraffic();
            round.pauseTraffic();
            List<Exchange> before = round.journal().exchanges();
            service.runFor(Duration.ofMillis(300));
            assertThat(round.journal().exchanges()).as("requests in the pause").hasSameSizeAs(before);

            round.resumeTraffic();
            await("more requests").atMost(LIMIT).until(() -> round.journal().exchanges().size() > before.size() + 50);

            assertThat(ordersOf(round.journal().exchanges().stream().skip(before.size())))
                    .doesNotContainAnyElementsOf(ordersOf(before.stream()));
        });
    }

    private static List<PlaceOrderRequest> ordersOf(Stream<Exchange> exchanges) {
        return exchanges.map(exchange -> exchange.request().order()).toList();
    }

    /** Its book belongs to the old tables. So it would write old orders into the new ones. */
    @Test
    void should_not_clear_the_exchange_while_a_service_runs() throws Exception {
        play("first", 4, round -> {
            round.startService();
            round.continueTraffic();

            assertThatThrownBy(() -> play("second", 5, none -> { })).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("8080");
            assertThat(count("SELECT count(*) FROM instrument")).isEqualTo(8);
        });
    }
}
