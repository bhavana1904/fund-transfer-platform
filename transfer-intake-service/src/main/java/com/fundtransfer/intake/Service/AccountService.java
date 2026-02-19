package com.fundtransfer.intake.Service;

import java.time.Instant;

import com.fundtransfer.intake.Dto.CreateAccountRequest;
import com.fundtransfer.intake.Model.AccountDocument;
import com.fundtransfer.intake.Repository.AccountRepository;
import org.springframework.stereotype.Service;

@Service
public class AccountService {

    private final AccountRepository repo;

    public AccountService(AccountRepository repo) {
        this.repo = repo;
    }

    public AccountDocument create(CreateAccountRequest req) {
        AccountDocument a = new AccountDocument();
        a.setAccountId(req.accountId());
        a.setCustomerName(req.customerName());
        a.setRoutingNumber(req.routingNumber());
        a.setCurrency(req.currency().toUpperCase());
        a.setAvailableBalance(req.openingBalance());
        a.setStatus("ACTIVE");
        a.setCreatedAt(Instant.now());
        a.setUpdatedAt(Instant.now());
        return repo.save(a);
    }

    public AccountDocument get(String accountId) {
        return repo.findById(accountId).orElseThrow(() -> new IllegalArgumentException("Account not found"));
    }
}
