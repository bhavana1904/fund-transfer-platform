package com.fundtransfer.intake.Dto;


import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

public record CreateTransferRequest(
        @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
        @NotBlank @Size(min = 3, max = 3) String currency,
        @NotBlank String geography,
        @Valid @NotNull Account fromAccount,
        @Valid @NotNull Account toAccount,
        @NotBlank String purpose
) {
    public record Account(
            @NotBlank String accountNumber,
            @NotBlank @Pattern(regexp = "^[0-9]{9}$") String routingNumber,
            @NotBlank String name
    ) {}
}
