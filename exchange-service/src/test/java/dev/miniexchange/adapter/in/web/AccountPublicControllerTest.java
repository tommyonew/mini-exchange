package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static dev.miniexchange.adapter.in.web.WebTestSetup.assertUnknown;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

@WebMvcTest(AccountPublicController.class)
@Import(WebTestSetup.class)
class AccountPublicControllerTest {

    @Autowired
    private MockMvcTester http;

    @MockitoBean
    private GetBalancesUseCase getBalances;

    @Test
    void should_return_200_when_account_has_balances() {
        given(getBalances.execute(7))
                .willReturn(List.of(new BalanceView("ALFA", 100, 0), new BalanceView("IDR", 90_000, 910_000)));

        assertThat(http.get().uri("/api/v1/accounts/7/balances"))
                .hasStatus(200)
                .hasContentType(APPLICATION_JSON)
                .bodyJson().isStrictlyEqualTo("""
                        [ { "asset": "ALFA", "available": 100, "held": 0 },
                          { "asset": "IDR", "available": 90000, "held": 910000 } ]""");
    }

    @Test
    void should_return_the_status_of_the_spec() {
        given(getBalances.execute(7)).willThrow(new AccountNotFoundException("The reason"));

        assertError(http.get().uri("/api/v1/accounts/7/balances").exchange(), 404, "ACCOUNT_NOT_FOUND", "The reason");
    }

    /** Account 0 is EXTERNAL. Its balance is not for clients. */
    @ParameterizedTest
    @ValueSource(strings = {"0", "-1"})
    void should_return_400_when_field_is_out_of_range(String accountId) {
        assertNotAllowed(accountId);
    }

    @ParameterizedTest
    @ValueSource(strings = {"abc", "7.5", "9223372036854775808"})
    void should_return_400_when_account_id_is_not_a_number(String accountId) {
        assertNotAllowed(accountId);
    }

    @Test
    void should_hide_details_when_error_is_unexpected() {
        given(getBalances.execute(7)).willThrow(new DataAccessResourceFailureException("SELECT * FROM balance failed"));

        assertUnknown(http.get().uri("/api/v1/accounts/7/balances").exchange());
    }

    /** The reply 406 comes from Spring, before a controller is asked. */
    @ParameterizedTest
    @ValueSource(strings = {"text/plain", "application/yaml", "wrong"})
    void should_return_406_when_client_does_not_accept_json(String type) {
        assertThat(http.get().uri("/api/v1/accounts/7/balances").header("Accept", type)).hasStatus(406);

        verifyNoInteractions(getBalances);
    }

    private void assertNotAllowed(String accountId) {
        assertError(http.get().uri("/api/v1/accounts/{accountId}/balances", accountId).exchange(),
                400, "VALIDATION_FAILED", "Missing or not allowed: accountId");
        verifyNoInteractions(getBalances);
    }
}
