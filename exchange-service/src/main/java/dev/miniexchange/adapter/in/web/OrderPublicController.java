package dev.miniexchange.adapter.in.web;

import dev.miniexchange.api.OrderResponse;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.application.port.in.CancelOutcome;
import dev.miniexchange.application.port.in.FindOrderUseCase;
import dev.miniexchange.application.port.in.GetOrderUseCase;
import dev.miniexchange.application.port.in.PlaceOrderResult;
import dev.miniexchange.application.port.in.PlaceOrderUseCase;
import dev.miniexchange.application.port.in.RequestCancelUseCase;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * It names the formats of the body and of the reply. So Spring refuses any other format before a use case runs, and not
 * after the order is stored. This does not cover a charset for the reply, which WebConfig ignores. A YAML body would
 * also miss the strict rules for JSON.
 */
@RestController
@RequestMapping(path = "/api/v1/orders", produces = MediaType.APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
public class OrderPublicController {

    private static final String CLIENT_ORDER_ID = "[A-Za-z0-9_-]{1,64}";

    private final PlaceOrderUseCase placeOrder;
    private final RequestCancelUseCase requestCancel;
    private final GetOrderUseCase getOrder;
    private final FindOrderUseCase findOrder;
    private final ExchangeWebMapper mapper;

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OrderResponse> place(@Valid @RequestBody PlaceOrderRequest request) {
        PlaceOrderResult result = placeOrder.execute(mapper.toCommand(request));
        return ResponseEntity.status(result.created() ? HttpStatus.CREATED : HttpStatus.OK)
                .body(mapper.toResponse(result.order()));
    }

    /** The order is read after the cancel is stored, so the reply never shows an older state. */
    @PostMapping("/{orderId}/cancel")
    public ResponseEntity<OrderResponse> cancel(@PathVariable long orderId) {
        CancelOutcome outcome = requestCancel.execute(orderId);
        return ResponseEntity.status(outcome == CancelOutcome.STORED ? HttpStatus.ACCEPTED : HttpStatus.OK)
                .body(mapper.toResponse(getOrder.execute(orderId)));
    }

    @GetMapping("/{orderId}")
    public OrderResponse get(@PathVariable long orderId) {
        return mapper.toResponse(getOrder.execute(orderId));
    }

    @GetMapping
    public OrderResponse find(@RequestParam @Min(1) long accountId,
                              @RequestParam @Pattern(regexp = CLIENT_ORDER_ID) String clientOrderId) {
        return mapper.toResponse(findOrder.execute(accountId, clientOrderId));
    }
}
