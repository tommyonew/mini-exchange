package dev.miniexchange.application.port.in;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.matching.LiveOrder;
import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class PartitionClaimTest {

    @Test
    void should_keep_its_own_orders_when_the_list_of_the_caller_changes() {
        LiveOrder order = new LiveOrder(1, new OrderTerms(8, "ALFA", Side.SELL, 9_000, 100), 40, 1);
        List<LiveOrder> orders = new ArrayList<>(List.of(order));
        PartitionClaim claim = new PartitionClaim(1, orders);

        orders.clear();

        assertThat(claim.liveOrders()).containsExactly(order).isUnmodifiable();
    }
}
