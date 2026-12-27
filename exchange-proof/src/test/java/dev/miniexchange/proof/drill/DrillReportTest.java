package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.ClientJournal.Stored;
import dev.miniexchange.proof.drill.ClientJournal.Unknown;
import java.nio.file.Path;
import java.time.Instant;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DrillReportTest {

    private static final Reply STORED = new Stored(new OrderResponse(950, 3, "s1-c2-100", "ALFA", OrderSide.BUY, 9100,
            100, 0, "ACCEPTED", Instant.parse("2026-12-25T03:00:00Z"), null));

    /** Traffic that is mostly refused proves little. So the report shows it. */
    @Test
    void should_count_the_replies_by_their_kind(@TempDir Path reports) throws Exception {
        ClientJournal journal = new ClientJournal();
        Place order = new Place(new PlaceOrderRequest(3L, "s1-c2-100", "ALFA", OrderSide.BUY, 9100L, 100L));
        Stream.of(STORED, new Refused(503, "BACKLOG_FULL"), new Unknown("No reply"), STORED, STORED,
                new Refused(422, "INSUFFICIENT_FUNDS"), new Refused(503, "BACKLOG_FULL"))
                .forEach(reply -> journal.write(journal.write(order), reply));
        DrillReport report = new DrillReport(reports, "R", 1);

        report.tellReplies(journal);

        assertThat(report.write()).contains(
                "     replies: {422 INSUFFICIENT_FUNDS=1, 503 BACKLOG_FULL=2, stored=3, unknown=1}");
    }
}
