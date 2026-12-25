package dev.miniexchange.domain.exception;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ExchangeExceptionTest {

    @ParameterizedTest
    @MethodSource("oneErrorForEachCode")
    void should_carry_its_code(ExchangeException error, ErrorCode code) {
        assertThat(error.code()).isEqualTo(code);
    }

    @Test
    void should_carry_its_message() {
        assertThat(new OrderNotFoundException("Order 123 does not exist")).hasMessage("Order 123 does not exist");
    }

    private static Stream<Arguments> oneErrorForEachCode() {
        return Stream.of(
                arguments(new SymbolNotFoundException("test"), ErrorCode.SYMBOL_NOT_FOUND),
                arguments(new AccountNotFoundException("test"), ErrorCode.ACCOUNT_NOT_FOUND),
                arguments(new OrderNotFoundException("test"), ErrorCode.ORDER_NOT_FOUND),
                arguments(new OrderAlreadyFilledException("test"), ErrorCode.ORDER_ALREADY_FILLED),
                arguments(new ClientOrderIdReusedException("test"), ErrorCode.CLIENT_ORDER_ID_REUSED),
                arguments(new DepositIdReusedException("test"), ErrorCode.DEPOSIT_ID_REUSED),
                arguments(new InsufficientFundsException("test"), ErrorCode.INSUFFICIENT_FUNDS),
                arguments(new BacklogFullException("test"), ErrorCode.BACKLOG_FULL),
                arguments(new PartitionFencedException("test"), ErrorCode.PARTITION_FENCED));
    }
}
