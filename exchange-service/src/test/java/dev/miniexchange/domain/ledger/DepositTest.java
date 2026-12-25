package dev.miniexchange.domain.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class DepositTest {

    private static final String LONGEST_ID = "d".repeat(64);

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, 1_000_000_000_000_001L})
    void should_refuse_amount_when_out_of_range(long amount) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Deposit("d-1", 7, "IDR", amount))
                .withMessageContaining("amount");
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 1_000_000_000_000_000L})
    void should_accept_amount_when_on_the_edge(long amount) {
        assertThat(new Deposit("d-1", 7, "IDR", amount).amount()).isEqualTo(amount);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", " ", "d 1", "d.1", "d/1", "d:1", "é", "d-1\n"})
    void should_refuse_deposit_id_when_it_has_other_characters(String depositId) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Deposit(depositId, 7, "IDR", 1_000_000))
                .withMessageContaining("depositId");
    }

    @Test
    void should_refuse_deposit_id_when_it_is_too_long() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Deposit(LONGEST_ID + "d", 7, "IDR", 1_000_000))
                .withMessageContaining("depositId");
    }

    @Test
    void should_accept_deposit_id_when_it_has_64_characters() {
        assertThat(new Deposit(LONGEST_ID, 7, "IDR", 1_000_000).depositId()).isEqualTo(LONGEST_ID);
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0})
    void should_refuse_account_when_it_is_external(long accountId) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Deposit("d-1", accountId, "IDR", 1_000_000))
                .withMessageContaining("accountId");
    }

    @Test
    void should_accept_account_when_it_is_the_first_client() {
        assertThat(new Deposit("d-1", 1, "IDR", 1_000_000).accountId()).isEqualTo(1);
    }

    @Test
    void should_refuse_asset_when_missing() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new Deposit("d-1", 7, null, 1_000_000))
                .withMessageContaining("asset");
    }
}
