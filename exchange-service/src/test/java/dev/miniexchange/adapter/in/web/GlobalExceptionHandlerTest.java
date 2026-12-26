package dev.miniexchange.adapter.in.web;

import static dev.miniexchange.adapter.in.web.WebTestSetup.assertUnknown;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;

import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import dev.miniexchange.domain.exception.OrderNotFoundException;
import dev.miniexchange.domain.exception.PartitionFencedException;
import jakarta.validation.ConstraintViolationException;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.TypeMismatchException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

/** Which errors become a 500, and what the log shows. The status of each expected error is in the controller tests. */
@WebMvcTest(OrderPublicController.class)
@Import(WebTestSetup.class)
@ExtendWith(OutputCaptureExtension.class)
class GlobalExceptionHandlerTest {

    @Autowired
    private MockMvcTester http;

    @MockitoBean
    private PlaceOrderUseCase placeOrder;

    @MockitoBean
    private RequestCancelUseCase requestCancel;

    @MockitoBean
    private GetOrderUseCase getOrder;

    @MockitoBean
    private FindOrderUseCase findOrder;

    /**
     * A 4xx reply would say that nothing is stored, and nobody knows that. So an error that looks like a wrong request
     * is still a 500 when it comes from inside, also with an expected error as its cause.
     */
    @ParameterizedTest
    @MethodSource
    void should_return_500_when_error_comes_from_inside(Throwable error) {
        given(getOrder.execute(123)).willThrow(error);

        assertUnknown(getOrder());
    }

    static Stream<Throwable> should_return_500_when_error_comes_from_inside() {
        return Stream.of(
                new IllegalArgumentException("quantity must be 1 to 10000000, not 0"),
                new TypeMismatchException("abc", Long.class),
                new ConstraintViolationException("must not be null", Set.of()),
                new NoSuchElementException("No value present"),
                new IllegalStateException(new OrderNotFoundException("Order 123 does not exist")),
                new PartitionFencedException("Partition 0 has a newer engine"),
                new StackOverflowError());
    }

    @Test
    void should_log_the_error_once_with_its_stack_trace_when_it_is_unexpected(CapturedOutput log) {
        given(getOrder.execute(123)).willThrow(new IllegalStateException("The connection is closed"));

        getOrder();

        assertThat(linesOfTheHandler(log)).singleElement().asString().contains(" ERROR ", "GET /api/v1/orders/123");
        assertThat(log).containsOnlyOnce("java.lang.IllegalStateException: The connection is closed")
                .contains("\tat " + OrderPublicController.class.getName());
    }

    @Test
    void should_log_one_line_and_no_error_when_error_is_expected(CapturedOutput log) {
        given(getOrder.execute(123)).willThrow(new OrderNotFoundException("Order 123 does not exist"));

        getOrder();

        assertThat(linesOfTheHandler(log)).singleElement().asString()
                .contains(" INFO ", "ORDER_NOT_FOUND", "Order 123 does not exist");
        assertThat(log).doesNotContain(" ERROR ", OrderNotFoundException.class.getName());
    }

    /** The output also has the start of Spring when this class runs alone. */
    private static Stream<String> linesOfTheHandler(CapturedOutput log) {
        return log.toString().lines().filter(line -> line.contains("GlobalExceptionHandler "));
    }

    private MvcTestResult getOrder() {
        return http.get().uri("/api/v1/orders/123").exchange();
    }
}
