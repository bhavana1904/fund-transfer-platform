package com.fundtransfer.intake.Dto;


import java.math.BigDecimal;
import java.time.Instant;

public record TransferResponse(
        String transferId,
        String clientId,
        String idempotencyKey,
        BigDecimal amount,
        String currency,
        String geography,
        Account fromAccount,
        Account toAccount,
        String purpose,
        String status,
        String statusReason,
        Instant createdAt,
        Instant updatedAt
) {
    public record Account(
            String accountNumber,
            String routingNumber,
            String name
    ) {}
}
