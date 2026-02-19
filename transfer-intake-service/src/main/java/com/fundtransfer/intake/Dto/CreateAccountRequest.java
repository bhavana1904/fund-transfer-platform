package com.fundtransfer.intake.Dto;




import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

public record CreateAccountRequest(
        @NotBlank String accountId,
        @NotBlank String customerName,
        @NotBlank @Pattern(regexp = "^[0-9]{9}$") String routingNumber,
        @NotBlank @Size(min = 3, max = 3) String currency,
        @NotNull @DecimalMin(value = "0.00") BigDecimal openingBalance
) {}
