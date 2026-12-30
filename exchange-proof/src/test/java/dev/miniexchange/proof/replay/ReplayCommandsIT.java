package dev.miniexchange.proof.replay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import dev.miniexchange.domain.order.Side;
import dev.miniexchange.proof.replay.ReplayCheck.Difference;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The commands themselves can be wrong, and then the replay proves nothing. No query of the audit sees most of these
 * errors. A cancel that came too late is the best place for them, because it changes no trade and no order.
 */
class ReplayCommandsIT extends ReplayCheckSetup {

    private static final Duration HANG_LIMIT = Duration.ofSeconds(60);
    private static final String SKIPPED = "skipped as a duplicate or as too early";
    private static final String WITHOUT_OUTBOX_ROW = "Processed[partitionId=0, outboxRow=Optional.empty]";

    @Test
    void should_report_a_difference_when_a_processed_command_has_no_outbox_row() {
        change("DELETE FROM outbox WHERE event_id = ?", "CANCEL:" + filledSell);

        assertThat(replay.replay()).containsExactly(
                new Difference("command CANCEL:" + filledSell, "nothing", WITHOUT_OUTBOX_ROW));
    }

    @Test
    void should_report_a_difference_when_a_processed_command_never_had_an_order() {
        change("INSERT INTO processed_event (event_id, partition_id, seq, processed_at) "
                + "VALUES ('PLACE:0', 0, 8, now())");

        assertThat(replay.replay()).containsExactly(
                new Difference("command PLACE:0", "nothing", WITHOUT_OUTBOX_ROW));
    }

    @Test
    void should_report_the_order_and_its_commands_when_a_processed_order_is_deleted() {
        change("DELETE FROM orders WHERE id = ?", cancelledSell);

        assertThat(replay.replay()).containsExactlyInAnyOrder(
                new Difference("order " + cancelledSell, "OrderChange[orderId=" + cancelledSell
                        + ", status=CANCELLED, filledQuantity=0, seq=6]", "nothing"),
                new Difference("command PLACE:" + cancelledSell, "nothing", processed(0, 0, "ALFA", cancelledSell,
                        placePayload(cancelledSell, 9_500))),
                new Difference("command CANCEL:" + cancelledSell, "nothing", processed(0, 0, "ALFA", cancelledSell,
                        cancelPayload(cancelledSell, "ALFA"))));
    }

    @Test
    void should_report_a_difference_when_a_cancel_was_processed_in_another_partition() {
        change("UPDATE processed_event SET partition_id = 1, seq = 1 WHERE event_id = ?", "CANCEL:" + filledSell);

        assertThat(replay.replay()).containsExactly(new Difference("command CANCEL:" + filledSell, SKIPPED,
                processed(1, 0, "ALFA", filledSell, cancelPayload(filledSell, "ALFA"))));
    }

    /** The engine of the other partition does the same with these two commands, so only the partition is wrong. */
    @Test
    void should_report_a_difference_when_an_order_was_processed_in_another_partition() {
        change("UPDATE processed_event SET partition_id = 1 WHERE event_id = ?", "PLACE:" + cancelledSell);
        change("UPDATE processed_event SET partition_id = 1 WHERE event_id = ?", "CANCEL:" + cancelledSell);

        String place = placePayload(cancelledSell, 9_500);
        String cancel = cancelPayload(cancelledSell, "ALFA");
        assertThat(replay.replay()).containsExactly(
                new Difference("command PLACE:" + cancelledSell, processed(0, 0, "ALFA", cancelledSell, place),
                        processed(1, 0, "ALFA", cancelledSell, place)),
                new Difference("command CANCEL:" + cancelledSell, processed(0, 0, "ALFA", cancelledSell, cancel),
                        processed(1, 0, "ALFA", cancelledSell, cancel)));
    }

    /** The engine must skip this cancel, because it has not seen the order. */
    @Test
    void should_report_a_difference_when_a_cancel_was_processed_before_its_order() {
        steps.requestCancel(waitingBuy);
        change("INSERT INTO processed_event (event_id, partition_id, seq, processed_at) VALUES (?, 0, 8, now())",
                "CANCEL:" + waitingBuy);

        assertThat(replay.replay()).containsExactly(new Difference("command CANCEL:" + waitingBuy, SKIPPED,
                processed(0, 0, "ALFA", waitingBuy, cancelPayload(waitingBuy, "ALFA"))));
    }

    @Test
    void should_report_a_difference_when_the_outbox_row_of_a_cancel_does_not_fit_its_order() {
        String right = processed(0, 0, "ALFA", filledSell, cancelPayload(filledSell, "ALFA"));

        assertThat(differenceAfter("partition_id = 1")).isEqualTo(new Difference("command CANCEL:" + filledSell, right,
                processed(0, 1, "ALFA", filledSell, cancelPayload(filledSell, "ALFA"))));
        assertThat(differenceAfter("partition_id = 0, message_key = 'BETA'").stored())
                .isEqualTo(processed(0, 0, "BETA", filledSell, cancelPayload(filledSell, "ALFA")));
        assertThat(differenceAfter("message_key = 'ALFA', order_id = " + filledBuy).stored())
                .isEqualTo(processed(0, 0, "ALFA", filledBuy, cancelPayload(filledSell, "ALFA")));
        assertThat(differenceAfter("order_id = " + filledSell + ", payload = replace(payload, 'ALFA', 'BETA')")
                .stored()).isEqualTo(processed(0, 0, "ALFA", filledSell, cancelPayload(filledSell, "BETA")));
        assertThat(differenceAfter("payload = '{}'")).isEqualTo(new Difference("command CANCEL:" + filledSell, right,
                processed(0, 0, "ALFA", filledSell, "{}")));
    }

    /** The order was cancelled before it traded. So its state is the same with the wrong price or quantity. */
    @ParameterizedTest
    @CsvSource({"9500, 9600", "'\"quantity\":50', '\"quantity\":51'"})
    void should_report_a_difference_when_the_payload_has_other_terms_than_its_order(String right, String wrong) {
        change("UPDATE outbox SET payload = replace(payload, ?, ?) WHERE event_id = ?", right, wrong,
                "PLACE:" + cancelledSell);

        String payload = placePayload(cancelledSell, 9_500);
        assertThat(replay.replay()).containsExactly(new Difference("command PLACE:" + cancelledSell,
                processed(0, 0, "ALFA", cancelledSell, payload),
                processed(0, 0, "ALFA", cancelledSell, payload.replace(right, wrong))));
    }

    /**
     * The engine refuses an order that is in its book already. The replay must report that and not fail. It never
     * places the cancelled order, so the cancel comes too early for it.
     */
    @Test
    void should_skip_the_second_command_when_two_commands_place_the_same_order() {
        change("UPDATE outbox SET payload = (SELECT payload FROM outbox WHERE event_id = ?) WHERE event_id = ?",
                "PLACE:" + partlyFilledBuy, "PLACE:" + cancelledSell);

        assertThatCode(replay::replay).doesNotThrowAnyException();
        assertThat(replay.replay()).extracting(Difference::subject, Difference::replayed).containsExactlyInAnyOrder(
                tuple("command PLACE:" + cancelledSell, SKIPPED), tuple("command CANCEL:" + cancelledSell, SKIPPED),
                tuple("order " + cancelledSell, "OrderChange[orderId=" + cancelledSell
                        + ", status=ACCEPTED, filledQuantity=0, seq=0]"));
    }

    /** Now the wrong command comes first. The partly filled buy is missing, so nobody buys what Bob sells later. */
    @Test
    void should_skip_the_command_of_an_order_when_another_command_has_placed_it_before() {
        change("UPDATE outbox SET payload = (SELECT payload FROM outbox WHERE event_id = ?) WHERE event_id = ?",
                "PLACE:" + cancelledSell, "PLACE:" + partlyFilledBuy);

        assertThatCode(replay::replay).doesNotThrowAnyException();
        assertThat(replay.replay()).contains(new Difference("command PLACE:" + cancelledSell, SKIPPED,
                processed(0, 0, "ALFA", cancelledSell, placePayload(cancelledSell, 9_500))));
        assertThat(replay.replay()).extracting(Difference::subject).containsExactlyInAnyOrder(
                "command PLACE:" + partlyFilledBuy, "command PLACE:" + cancelledSell, "order " + partlyFilledBuy,
                "order " + sellBelowTheBuy, "order " + cancelledSell, "trade 0:5:1");
    }

    /**
     * A batch commits between two queries of the replay. The lock holds back the query for the orders until then. If
     * the replay saw two moments, the order would be open without a processed command.
     */
    @Test
    void should_find_no_difference_when_a_batch_commits_during_the_replay() throws Exception {
        CompletableFuture<List<Difference>> answer = transaction.execute(open -> {
            jdbc.execute("LOCK TABLE orders IN ACCESS EXCLUSIVE MODE");
            CompletableFuture<List<Difference>> running = CompletableFuture.supplyAsync(replay::replay);
            await().atMost(HANG_LIMIT).until(() -> running.isDone() || isWaitingForTheOrders());
            place(ALICE, Side.BUY, 8_000, 5);
            settleTheCommandsOfTheOutbox();
            return running;
        });

        assertThat(answer.get(60, TimeUnit.SECONDS)).isEmpty();
        assertThat(rows("max(seq)", "processed_event")).as("the batch has committed").containsExactly("9");
    }

    private boolean isWaitingForTheOrders() {
        return jdbc.queryForObject("SELECT count(*) FROM pg_locks WHERE relation = 'orders'::regclass AND NOT granted",
                Long.class) > 0;
    }

    private Difference differenceAfter(String wrongFields) {
        change("UPDATE outbox SET " + wrongFields + " WHERE event_id = ?", "CANCEL:" + filledSell);
        List<Difference> differences = replay.replay();
        assertThat(differences).as("after %s", wrongFields).hasSize(1);
        return differences.get(0);
    }

    private static String processed(int processedIn, int sentTo, String key, long orderId, String payload) {
        return ("Processed[partitionId=%d, outboxRow=Optional["
                + "OutboxRow[partitionId=%d, key=%s, orderId=%d, createdAt=2026-12-25T03:00:00.123456Z, payload=%s]]]")
                .formatted(processedIn, sentTo, key, orderId, payload);
    }

    private static String cancelPayload(long orderId, String symbol) {
        return """
                {"eventId":"CANCEL:%d","eventType":"CANCEL_REQUESTED","source":"exchange-intake",\
                "timestamp":"2026-12-25T03:00:00.123456Z","version":1,"orderId":%d,"symbol":"%s"}\
                """.formatted(orderId, orderId, symbol);
    }

    /** The sell order of Bob that is cancelled later. */
    private static String placePayload(long orderId, long limitPrice) {
        return """
                {"eventId":"PLACE:%d","eventType":"ORDER_PLACED","source":"exchange-intake",\
                "timestamp":"2026-12-25T03:00:00.123456Z","version":1,"orderId":%d,"symbol":"ALFA",\
                "accountId":8,"side":"SELL","limitPrice":%d,"quantity":50}\
                """.formatted(orderId, orderId, limitPrice);
    }
}
