package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.springframework.http.MediaType.APPLICATION_JSON;

import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.domain.exception.DepositIdReusedException;
import dev.miniexchange.domain.exception.ExchangeException;
import dev.miniexchange.domain.exception.SymbolNotFoundException;
import dev.miniexchange.domain.ledger.Deposit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

@WebMvcTest(DepositInternalController.class)
@Import(WebTestSetup.class)
class DepositInternalControllerTest {

    private static final String DEPOSIT = """
            { "depositId": "d-1", "accountId": 7, "asset": "IDR", "amount": 1000000 }""";

    @Autowired
    private MockMvcTester http;

    @MockitoBean
    private DepositUseCase deposits;

    @Test
    void should_return_201_when_new() {
        given(deposits.execute(new Deposit("d-1", 7, "IDR", 1_000_000))).willReturn(true);

        assertThat(deposit(DEPOSIT)).hasStatus(201).hasContentType(APPLICATION_JSON)
                .bodyJson().isStrictlyEqualTo(DEPOSIT);
    }

    @Test
    void should_return_200_when_repeated() {
        given(deposits.execute(new Deposit("d-1", 7, "IDR", 1_000_000))).willReturn(false);

        assertThat(deposit(DEPOSIT)).hasStatus(200).hasContentType(APPLICATION_JSON)
                .bodyJson().isStrictlyEqualTo(DEPOSIT);
    }

    @ParameterizedTest
    @MethodSource
    void should_return_the_status_of_the_spec(ExchangeException error, int status, String code) {
        given(deposits.execute(any())).willThrow(error);

        assertError(deposit(DEPOSIT), status, code, "The reason");
    }

    static Stream<Arguments> should_return_the_status_of_the_spec() {
        return Stream.of(
                arguments(new SymbolNotFoundException("The reason"), 404, "SYMBOL_NOT_FOUND"),
                arguments(new DepositIdReusedException("The reason"), 409, "DEPOSIT_ID_REUSED"));
    }

    private MvcTestResult deposit(String json) {
        return http.post().uri("/internal/api/v1/deposits").contentType(APPLICATION_JSON).content(json).exchange();
    }
}
