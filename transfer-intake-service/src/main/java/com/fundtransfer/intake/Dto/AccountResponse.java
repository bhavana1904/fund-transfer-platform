package com.fundtransfer.intake.Dto;




import java.math.BigDecimal;
import java.time.Instant;

public record AccountResponse(
        String accountId,
        String customerName,
        String routingNumber,
        String currency,
        BigDecimal availableBalance,
        String status,
        Instant createdAt,
        Instant updatedAt
) {}
