package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import dev.miniexchange.application.port.in.BalanceView;
import dev.miniexchange.application.port.in.GetBalancesUseCase;
import dev.miniexchange.domain.exception.AccountNotFoundException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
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
}
