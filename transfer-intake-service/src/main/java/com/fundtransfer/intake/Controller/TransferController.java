package com.fundtransfer.intake.api;

import com.fundtransfer.intake.Dto.CreateTransferRequest;
import com.fundtransfer.intake.Dto.TransferResponse;
import com.fundtransfer.intake.Model.TransferDocument;
import com.fundtransfer.intake.Service.TransferService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/transfers")
public class TransferController {

    private final TransferService service;

    public TransferController(TransferService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<TransferResponse> create(
            @RequestHeader("Client-Id") String clientId,
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody CreateTransferRequest request
    ) {
        TransferDocument t = service.createOrGet(clientId, idempotencyKey, request);
        return ResponseEntity.ok(toResponse(t));
    }

    @GetMapping("/{transferId}")
    public ResponseEntity<TransferResponse> get(@PathVariable String transferId) {
        TransferDocument t = service.get(transferId);
        return ResponseEntity.ok(toResponse(t));
    }

    private TransferResponse toResponse(TransferDocument t) {

        TransferResponse.Account from = null;
        if (t.getFromAccount() != null) {
            from = new TransferResponse.Account(
                    t.getFromAccount().getAccountNumber(),
                    t.getFromAccount().getRoutingNumber(),
                    t.getFromAccount().getName()
            );
        }

        TransferResponse.Account to = null;
        if (t.getToAccount() != null) {
            to = new TransferResponse.Account(
                    t.getToAccount().getAccountNumber(),
                    t.getToAccount().getRoutingNumber(),
                    t.getToAccount().getName()
            );
        }

        return new TransferResponse(
                t.getTransferId(),
                t.getClientId(),
                t.getIdempotencyKey(),
                t.getAmount(),
                t.getCurrency(),
                t.getGeography(),
                from,
                to,
                t.getPurpose(),
                t.getStatus(),
                t.getStatusReason(),
                t.getCreatedAt(),
                t.getUpdatedAt()
        );
    }
}
