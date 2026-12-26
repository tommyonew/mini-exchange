package dev.miniexchange.adapter.in.web;

import dev.miniexchange.api.DepositRequest;
import dev.miniexchange.api.DepositResponse;
import dev.miniexchange.application.port.in.DepositUseCase;
import dev.miniexchange.domain.ledger.Deposit;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** It names the formats for the same reason as OrderPublicController. */
@RestController
@RequestMapping(path = "/internal/api/v1/deposits", produces = MediaType.APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
public class DepositInternalController {

    private final DepositUseCase deposits;
    private final ExchangeWebMapper mapper;

    /** A repeated deposit has the same content as the stored one, so both replies show the request. */
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<DepositResponse> deposit(@Valid @RequestBody DepositRequest request) {
        Deposit deposit = mapper.toDeposit(request);
        boolean created = deposits.execute(deposit);
        return ResponseEntity.status(created ? HttpStatus.CREATED : HttpStatus.OK).body(mapper.toResponse(deposit));
    }
}
