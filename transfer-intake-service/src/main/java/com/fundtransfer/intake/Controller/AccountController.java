package com.fundtransfer.intake.Controller;


import com.fundtransfer.intake.Dto.AccountResponse;
import com.fundtransfer.intake.Dto.CreateAccountRequest;
import com.fundtransfer.intake.Model.AccountDocument;
import com.fundtransfer.intake.Service.AccountService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/accounts")
public class AccountController {

    private final AccountService service;

    public AccountController(AccountService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<AccountResponse> create(@Valid @RequestBody CreateAccountRequest req) {
        AccountDocument a = service.create(req);
        return ResponseEntity.ok(toResponse(a));
    }

    @GetMapping("/{accountId}")
    public ResponseEntity<AccountResponse> get(@PathVariable String accountId) {
        AccountDocument a = service.get(accountId);
        return ResponseEntity.ok(toResponse(a));
    }

    private AccountResponse toResponse(AccountDocument a) {
        return new AccountResponse(
                a.getAccountId(),
                a.getCustomerName(),
                a.getRoutingNumber(),
                a.getCurrency(),
                a.getAvailableBalance(),
                a.getStatus(),
                a.getCreatedAt(),
                a.getUpdatedAt()
        );
    }
}
