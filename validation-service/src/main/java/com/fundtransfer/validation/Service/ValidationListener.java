package com.fundtransfer.validation.Service;


import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fundtransfer.validation.Model.AccountDocument;
import com.fundtransfer.validation.Model.TransferDocument;
import com.fundtransfer.validation.Repository.AccountRepository;
import com.fundtransfer.validation.Repository.TransferRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class ValidationListener {

    private final TransferRepository transferRepo;
    private final AccountRepository accountRepo;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MongoTemplate mongoTemplate;

    private final String validatedTopic;
    private final String rejectedTopic;

    public ValidationListener(
            TransferRepository transferRepo,
            AccountRepository accountRepo,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MongoTemplate mongoTemplate,
            @Value("${app.kafka.topics.validated}") String validatedTopic,
            @Value("${app.kafka.topics.rejected}") String rejectedTopic
    ) {
        this.transferRepo = transferRepo;
        this.accountRepo = accountRepo;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.mongoTemplate = mongoTemplate;
        this.validatedTopic = validatedTopic;
        this.rejectedTopic = rejectedTopic;
    }

    @KafkaListener(topics = "${app.kafka.topics.initiated}")
    public void onInitiated(String message) throws Exception {

        Map<String, Object> event = objectMapper.readValue(message, Map.class);
        String transferId = (String) event.get("transferId");

        TransferDocument t = transferRepo.findById(transferId)
                .orElseThrow(() -> new IllegalArgumentException("Transfer not found: " + transferId));

        ValidationResult result = validateTransfer(t);

        if (result.valid) {
            updateStatusOnly(transferId, "VALIDATED", null);
            kafkaTemplate.send(validatedTopic, transferId, message);
        } else {
            updateStatusOnly(transferId, "REJECTED", result.reason);
            kafkaTemplate.send(rejectedTopic, transferId, message);
        }
    }

    private ValidationResult validateTransfer(TransferDocument t) {

        if (isBlank(t.getTransferId())) return ValidationResult.fail("MISSING_TRANSFER_ID");
        if (isBlank(t.getClientId())) return ValidationResult.fail("MISSING_CLIENT_ID");
        if (isBlank(t.getIdempotencyKey())) return ValidationResult.fail("MISSING_IDEMPOTENCY_KEY");

        if (t.getAmount() == null || t.getAmount().signum() <= 0) return ValidationResult.fail("INVALID_AMOUNT");
        if (isBlank(t.getCurrency()) || t.getCurrency().trim().length() != 3) return ValidationResult.fail("INVALID_CURRENCY");
        if (isBlank(t.getGeography())) return ValidationResult.fail("MISSING_GEOGRAPHY");

        if (t.getFromAccount() == null) return ValidationResult.fail("MISSING_FROM_ACCOUNT");
        if (t.getToAccount() == null) return ValidationResult.fail("MISSING_TO_ACCOUNT");

        String fromAcc = safe(t.getFromAccount().getAccountNumber());
        String toAcc = safe(t.getToAccount().getAccountNumber());

        if (isBlank(fromAcc)) return ValidationResult.fail("MISSING_FROM_ACCOUNT_NUMBER");
        if (isBlank(toAcc)) return ValidationResult.fail("MISSING_TO_ACCOUNT_NUMBER");

        String fromRouting = safe(t.getFromAccount().getRoutingNumber());
        String toRouting = safe(t.getToAccount().getRoutingNumber());

        if (!isNineDigits(fromRouting)) return ValidationResult.fail("INVALID_FROM_ROUTING");
        if (!isNineDigits(toRouting)) return ValidationResult.fail("INVALID_TO_ROUTING");

        if (isBlank(t.getPurpose())) return ValidationResult.fail("MISSING_PURPOSE");

        Optional<AccountDocument> fromAccount = accountRepo.findById(fromAcc);
        Optional<AccountDocument> toAccount = accountRepo.findById(toAcc);

        if (fromAccount.isEmpty()) return ValidationResult.fail("FROM_ACCOUNT_NOT_FOUND");
        if (toAccount.isEmpty()) return ValidationResult.fail("TO_ACCOUNT_NOT_FOUND");

        if (!"ACTIVE".equalsIgnoreCase(safe(fromAccount.get().getStatus()))) return ValidationResult.fail("FROM_ACCOUNT_NOT_ACTIVE");
        if (!"ACTIVE".equalsIgnoreCase(safe(toAccount.get().getStatus()))) return ValidationResult.fail("TO_ACCOUNT_NOT_ACTIVE");

        if (!safe(fromAccount.get().getRoutingNumber()).equals(fromRouting)) return ValidationResult.fail("FROM_ROUTING_MISMATCH");
        if (!safe(toAccount.get().getRoutingNumber()).equals(toRouting)) return ValidationResult.fail("TO_ROUTING_MISMATCH");

        String transferCcy = t.getCurrency().trim().toUpperCase();
        if (!transferCcy.equalsIgnoreCase(safe(fromAccount.get().getCurrency()))) return ValidationResult.fail("FROM_CURRENCY_MISMATCH");
        if (!transferCcy.equalsIgnoreCase(safe(toAccount.get().getCurrency()))) return ValidationResult.fail("TO_CURRENCY_MISMATCH");

        return ValidationResult.ok();
    }

    private void updateStatusOnly(String transferId, String status, String reason) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("status", status)
                .set("statusReason", reason)
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private boolean isNineDigits(String value) {
        return value != null && value.matches("^[0-9]{9}$");
    }

    private boolean isBlank(String s) {
        return s == null || s.trim().isEmpty();
    }

    private String safe(String s) {
        return s == null ? "" : s.trim();
    }

    private static class ValidationResult {
        final boolean valid;
        final String reason;

        private ValidationResult(boolean valid, String reason) {
            this.valid = valid;
            this.reason = reason;
        }

        static ValidationResult ok() { return new ValidationResult(true, null); }
        static ValidationResult fail(String reason) { return new ValidationResult(false, reason); }
    }
}
