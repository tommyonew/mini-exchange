package dev.miniexchange.domain.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OrderTermsTest {

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, 100_000_001})
    void should_refuse_price_when_out_of_range(long limitPrice) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new OrderTerms(7, "ALFA", Side.BUY, limitPrice, 100))
                .withMessageContaining("limitPrice");
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 100_000_000})
    void should_accept_price_when_on_the_edge(long limitPrice) {
        assertThat(new OrderTerms(7, "ALFA", Side.BUY, limitPrice, 100).limitPrice()).isEqualTo(limitPrice);
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, 10_000_001})
    void should_refuse_quantity_when_out_of_range(long quantity) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new OrderTerms(7, "ALFA", Side.SELL, 9_100, quantity))
                .withMessageContaining("quantity");
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 10_000_000})
    void should_accept_quantity_when_on_the_edge(long quantity) {
        assertThat(new OrderTerms(7, "ALFA", Side.SELL, 9_100, quantity).quantity()).isEqualTo(quantity);
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0})
    void should_refuse_account_when_it_is_external(long accountId) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new OrderTerms(accountId, "ALFA", Side.BUY, 9_100, 100))
                .withMessageContaining("accountId");
    }

    @Test
    void should_accept_account_when_it_is_the_first_client() {
        assertThat(new OrderTerms(1, "ALFA", Side.BUY, 9_100, 100).accountId()).isEqualTo(1);
    }

    @Test
    void should_refuse_symbol_when_missing() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new OrderTerms(7, null, Side.BUY, 9_100, 100))
                .withMessageContaining("symbol");
    }

    @Test
    void should_refuse_side_when_missing() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new OrderTerms(7, "ALFA", null, 9_100, 100))
                .withMessageContaining("side");
    }
}
