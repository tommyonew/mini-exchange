package dev.miniexchange.application.port.in;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.miniexchange.domain.order.OrderTerms;
import dev.miniexchange.domain.order.Side;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class PlaceOrderCommandTest {

    private static final OrderTerms TERMS = new OrderTerms(7, "ALFA", Side.BUY, 9_100, 100);
    private static final String LONGEST_ID = "a".repeat(64);

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", " ", "a 1", "a.1", "a/1", "a:1", "é", "a-1\n"})
    void should_refuse_client_order_id_when_it_has_other_characters(String clientOrderId) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new PlaceOrderCommand(clientOrderId, TERMS))
                .withMessageContaining("clientOrderId");
    }

    @Test
    void should_refuse_client_order_id_when_it_is_too_long() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new PlaceOrderCommand(LONGEST_ID + "a", TERMS))
                .withMessageContaining("clientOrderId");
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "Z", "0", "-", "_", "az-AZ_09"})
    void should_accept_client_order_id_when_it_has_only_allowed_characters(String clientOrderId) {
        assertThat(new PlaceOrderCommand(clientOrderId, TERMS).clientOrderId()).isEqualTo(clientOrderId);
    }

    @Test
    void should_accept_client_order_id_when_it_has_64_characters() {
        assertThat(new PlaceOrderCommand(LONGEST_ID, TERMS).clientOrderId()).isEqualTo(LONGEST_ID);
    }

    @Test
    void should_refuse_terms_when_missing() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new PlaceOrderCommand("a-1", null))
                .withMessageContaining("terms");
    }
}
