package com.fundtransfer.ledger.service;



import com.fasterxml.jackson.databind.ObjectMapper;
import com.fundtransfer.ledger.db.AccountDocument;
import com.fundtransfer.ledger.db.AccountRepository;
import com.fundtransfer.ledger.db.LedgerEntryDocument;
import com.fundtransfer.ledger.db.LedgerRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class LedgerListener {

    private final MongoTemplate mongoTemplate;
    private final AccountRepository accountRepo;
    private final LedgerRepository ledgerRepo;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    private final String postedTopic;
    private final String failedTopic;

    public LedgerListener(
            MongoTemplate mongoTemplate,
            AccountRepository accountRepo,
            LedgerRepository ledgerRepo,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.posted}") String postedTopic,
            @Value("${app.kafka.topics.failed}") String failedTopic
    ) {
        this.mongoTemplate = mongoTemplate;
        this.accountRepo = accountRepo;
        this.ledgerRepo = ledgerRepo;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.postedTopic = postedTopic;
        this.failedTopic = failedTopic;
    }

    @KafkaListener(topics = "${app.kafka.topics.settled}")
    public void onSettled(String message) throws Exception {

        Map<String, Object> event = objectMapper.readValue(message, Map.class);
        String transferId = (String) event.get("transferId");

        if (transferId == null || transferId.trim().isEmpty()) {
            return;
        }

        if (ledgerRepo.existsByTransferId(transferId)) {
            return;
        }

        Map transfer = mongoTemplate.findOne(new Query(Criteria.where("_id").is(transferId)), Map.class, "transfers");
        if (transfer == null) {
            return;
        }

        String status = safe((String) transfer.get("status")).toUpperCase();
        if (!status.equals("SETTLED")) {
            return;
        }

        Object amtObj = transfer.get("amount");
        if (amtObj == null) {
            failTransfer(transferId, "LEDGER_MISSING_AMOUNT", "Amount missing");
            publishFailed(transferId, "LEDGER_MISSING_AMOUNT", "Amount missing");
            return;
        }

        BigDecimal amount = new BigDecimal(amtObj.toString());

        Map from = (Map) transfer.get("fromAccount");
        Map to = (Map) transfer.get("toAccount");
        if (from == null || to == null) {
            failTransfer(transferId, "LEDGER_PARTY_MISSING", "From or To account missing");
            publishFailed(transferId, "LEDGER_PARTY_MISSING", "From or To account missing");
            return;
        }

        String fromAcc = safe((String) from.get("accountNumber"));
        String toAcc = safe((String) to.get("accountNumber"));
        if (fromAcc.isEmpty() || toAcc.isEmpty()) {
            failTransfer(transferId, "LEDGER_ACCOUNT_NUMBER_MISSING", "Account number missing");
            publishFailed(transferId, "LEDGER_ACCOUNT_NUMBER_MISSING", "Account number missing");
            return;
        }

        Optional<AccountDocument> fromAccountOpt = accountRepo.findById(fromAcc);
        Optional<AccountDocument> toAccountOpt = accountRepo.findById(toAcc);

        if (fromAccountOpt.isEmpty() || toAccountOpt.isEmpty()) {
            failTransfer(transferId, "LEDGER_ACCOUNT_NOT_FOUND", "Account not found");
            publishFailed(transferId, "LEDGER_ACCOUNT_NOT_FOUND", "Account not found");
            return;
        }

        AccountDocument fromAccount = fromAccountOpt.get();
        AccountDocument toAccount = toAccountOpt.get();

        if (!"ACTIVE".equalsIgnoreCase(safe(fromAccount.getStatus()))
                || !"ACTIVE".equalsIgnoreCase(safe(toAccount.getStatus()))) {
            failTransfer(transferId, "LEDGER_ACCOUNT_NOT_ACTIVE", "Account not active");
            publishFailed(transferId, "LEDGER_ACCOUNT_NOT_ACTIVE", "Account not active");
            return;
        }

        BigDecimal fromBal = fromAccount.getAvailableBalance() == null ? BigDecimal.ZERO : fromAccount.getAvailableBalance();
        BigDecimal toBal = toAccount.getAvailableBalance() == null ? BigDecimal.ZERO : toAccount.getAvailableBalance();

        if (fromBal.compareTo(amount) < 0) {
            failTransfer(transferId, "INSUFFICIENT_FUNDS", "Insufficient funds");
            publishFailed(transferId, "INSUFFICIENT_FUNDS", "Insufficient funds");
            return;
        }

        BigDecimal newFromBal = fromBal.subtract(amount);
        BigDecimal newToBal = toBal.add(amount);

        updateAccountBalance(fromAcc, newFromBal);
        updateAccountBalance(toAcc, newToBal);

        LedgerEntryDocument debit = new LedgerEntryDocument();
        debit.setId(UUID.randomUUID().toString());
        debit.setTransferId(transferId);
        debit.setAccountId(fromAcc);
        debit.setEntryType("DEBIT");
        debit.setAmount(amount);
        debit.setCurrency(safe((String) transfer.get("currency")));
        debit.setCreatedAt(Instant.now());

        LedgerEntryDocument credit = new LedgerEntryDocument();
        credit.setId(UUID.randomUUID().toString());
        credit.setTransferId(transferId);
        credit.setAccountId(toAcc);
        credit.setEntryType("CREDIT");
        credit.setAmount(amount);
        credit.setCurrency(safe((String) transfer.get("currency")));
        credit.setCreatedAt(Instant.now());

        ledgerRepo.save(debit);
        ledgerRepo.save(credit);

        markPosted(transferId);

        publishPosted(transferId, fromAcc, toAcc, amount);
    }

    private void updateAccountBalance(String accountId, BigDecimal newBalance) {
        Query q = new Query(Criteria.where("_id").is(accountId));
        Update u = new Update()
                .set("availableBalance", newBalance)
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "accounts");
    }

    private void markPosted(String transferId) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("status", "POSTED")
                .set("statusReason", null)
                .set("postedAt", Instant.now())
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private void failTransfer(String transferId, String code, String detail) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("status", "FAILED")
                .set("statusReason", code)
                .set("ledgerFailureDetail", detail)
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private void publishPosted(String transferId, String fromAcc, String toAcc, BigDecimal amount) throws Exception {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("eventType", "TRANSFER_POSTED");
        e.put("transferId", transferId);
        e.put("fromAccount", fromAcc);
        e.put("toAccount", toAcc);
        e.put("amount", amount.toPlainString());
        e.put("eventTime", Instant.now().toString());
        kafkaTemplate.send(postedTopic, transferId, objectMapper.writeValueAsString(e));
    }

    private void publishFailed(String transferId, String code, String detail) throws Exception {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("eventType", "TRANSFER_FAILED");
        e.put("transferId", transferId);
        e.put("settlementCode", code);
        e.put("settlementDetail", detail);
        e.put("eventTime", Instant.now().toString());
        kafkaTemplate.send(failedTopic, transferId, objectMapper.writeValueAsString(e));
    }

    private String safe(String s) {
        return s == null ? "" : s.trim();
    }
}
