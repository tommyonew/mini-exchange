package dev.miniexchange.domain.matching;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.ledger.Bucket;
import dev.miniexchange.domain.ledger.Posting;
import dev.miniexchange.domain.ledger.PostingKind;
import dev.miniexchange.domain.ledger.PostingLine;
import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.Trade;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class EngineResultTest {

    private static final OrderChange CHANGE = new OrderChange(1, OrderStatus.FILLED, 100, 1);
    private static final Trade TRADE = new Trade(0, 2, 1, "ALFA", 1, 2, 9_000, 100);
    private static final Posting POSTING = new Posting(PostingKind.RELEASE, "RELEASE:1", List.of(
            new PostingLine(8, "ALFA", Bucket.HELD, -100),
            new PostingLine(8, "ALFA", Bucket.AVAILABLE, 100)));

    private final List<OrderChange> changes = new ArrayList<>(List.of(CHANGE));
    private final List<Trade> trades = new ArrayList<>(List.of(TRADE));
    private final List<Posting> postings = new ArrayList<>(List.of(POSTING));
    private final EngineResult result = new EngineResult(changes, trades, postings);

    @Test
    void should_keep_its_own_order_changes_when_the_list_of_the_caller_changes() {
        changes.clear();

        assertThat(result.orderChanges()).containsExactly(CHANGE).isUnmodifiable();
    }

    @Test
    void should_keep_its_own_trades_when_the_list_of_the_caller_changes() {
        trades.clear();

        assertThat(result.trades()).containsExactly(TRADE).isUnmodifiable();
    }

    @Test
    void should_keep_its_own_postings_when_the_list_of_the_caller_changes() {
        postings.clear();

        assertThat(result.postings()).containsExactly(POSTING).isUnmodifiable();
    }
}
