package com.fundtransfer.intake.Service;


import java.time.Instant;
import java.util.UUID;

import com.fundtransfer.intake.Dto.CreateTransferRequest;
import com.fundtransfer.intake.Kafka.TransferInitiatedProducer;
import com.fundtransfer.intake.Model.TransferDocument;
import com.fundtransfer.intake.Repository.TransferRepository;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

@Service
public class TransferService {

    private final TransferRepository repo;
    private final TransferInitiatedProducer producer;

    public TransferService(TransferRepository repo, TransferInitiatedProducer producer) {
        this.repo = repo;
        this.producer = producer;
    }

    public TransferDocument createOrGet(String clientId, String idempotencyKey, CreateTransferRequest req) {

        var existing = repo.findByClientIdAndIdempotencyKey(clientId, idempotencyKey);
        if (existing.isPresent()) {
            return existing.get();
        }

        TransferDocument t = new TransferDocument();
        t.setTransferId(UUID.randomUUID().toString());
        t.setClientId(clientId);
        t.setIdempotencyKey(idempotencyKey);

        t.setAmount(req.amount());
        t.setCurrency(req.currency().toUpperCase());
        t.setGeography(req.geography());
        t.setPurpose(req.purpose());

        TransferDocument.AccountDocument from = new TransferDocument.AccountDocument();
        from.setAccountNumber(req.fromAccount().accountNumber());
        from.setRoutingNumber(req.fromAccount().routingNumber());
        from.setName(req.fromAccount().name());
        t.setFromAccount(from);

        TransferDocument.AccountDocument to = new TransferDocument.AccountDocument();
        to.setAccountNumber(req.toAccount().accountNumber());
        to.setRoutingNumber(req.toAccount().routingNumber());
        to.setName(req.toAccount().name());
        t.setToAccount(to);

        t.setStatus("INITIATED");
        t.setStatusReason(null);
        t.setCreatedAt(Instant.now());
        t.setUpdatedAt(Instant.now());

        try {
            TransferDocument saved = repo.save(t);
            producer.publish(saved);
            return saved;
        } catch (DuplicateKeyException dup) {
            return repo.findByClientIdAndIdempotencyKey(clientId, idempotencyKey).orElseThrow(() -> dup);
        }
    }

    public TransferDocument get(String transferId) {
        return repo.findById(transferId).orElseThrow(() -> new IllegalArgumentException("Transfer not found"));
    }
}
