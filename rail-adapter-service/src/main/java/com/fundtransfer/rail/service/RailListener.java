package com.fundtransfer.rail.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fundtransfer.rail.db.TransferDocument;
import com.fundtransfer.rail.db.TransferRepository;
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
public class RailListener {

    private final TransferRepository transferRepo;
    private final MongoTemplate mongoTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    private final String settledTopic;
    private final String failedTopic;

    private final int maxAttempts;
    private final long initialBackoffMs;
    private final BigDecimal fedwireMaxAmount;

    public RailListener(
            TransferRepository transferRepo,
            MongoTemplate mongoTemplate,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.settled}") String settledTopic,
            @Value("${app.kafka.topics.failed}") String failedTopic,
            @Value("${railSim.maxAttempts}") int maxAttempts,
            @Value("${railSim.initialBackoffMs}") long initialBackoffMs,
            @Value("${railSim.fedwireMaxAmount}") BigDecimal fedwireMaxAmount
    ) {
        this.transferRepo = transferRepo;
        this.mongoTemplate = mongoTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.settledTopic = settledTopic;
        this.failedTopic = failedTopic;
        this.maxAttempts = maxAttempts;
        this.initialBackoffMs = initialBackoffMs;
        this.fedwireMaxAmount = fedwireMaxAmount;
    }

    @KafkaListener(topics = "${app.kafka.topics.routed}")
    public void onRouted(String message) throws Exception {

        Map<String, Object> routedEvent = objectMapper.readValue(message, Map.class);
        String transferId = (String) routedEvent.get("transferId");

        TransferDocument t = transferRepo.findById(transferId)
                .orElseThrow(() -> new IllegalArgumentException("Transfer not found: " + transferId));

        if (isFinalState(t.getStatus())) {
            return;
        }

        String rail = safe(t.getRail()).toUpperCase();
        if (!(rail.equals("FEDWIRE") || rail.equals("SWIFT") || rail.equals("CHIPS"))) {
            failTransfer(transferId, "RAIL_UNSUPPORTED", "Unsupported rail: " + t.getRail());
            publishFailed(transferId, t.getRail(), "RAIL_UNSUPPORTED", "Unsupported rail");
            return;
        }

        String railMessageId = UUID.randomUUID().toString();
        Map<String, Object> railMessage = buildFedwireStyleMessage(t, railMessageId);

        updateRailMessageOnly(transferId, railMessageId, railMessage);

        RailResult result = executeWithRetry(t, railMessageId);

        if (result.ackStatus.equals("ACK")) {
            settleTransfer(transferId, result.settlementCode, result.detail, result.attempts);
            publishSettled(transferId, t.getRail(), railMessageId, result.settlementCode, result.attempts);
        } else {
            failTransfer(transferId, result.settlementCode, result.detail);
            publishFailed(transferId, t.getRail(), result.settlementCode, result.detail);
        }
    }

    private RailResult executeWithRetry(TransferDocument t, String railMessageId) throws InterruptedException {

        long backoff = initialBackoffMs;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {

            RailResult r = simulateRail(t, railMessageId, attempt);

            if (r.ackStatus.equals("ACK")) {
                return r;
            }

            if (isRetryable(r.settlementCode)) {
                if (attempt < maxAttempts) {
                    Thread.sleep(backoff);
                    backoff = backoff * 2;
                    continue;
                }
                return new RailResult("NACK", "TIMEOUT_FINAL", "Timeout after retries", attempt);
            }

            return r;
        }

        return new RailResult("NACK", "UNKNOWN_ERROR", "Unexpected state", maxAttempts);
    }

    private RailResult simulateRail(TransferDocument t, String railMessageId, int attempt) {
        String rail = safe(t.getRail()).toUpperCase();
        if (rail.equals("FEDWIRE")) return simulateFedwire(t, railMessageId, attempt);
        if (rail.equals("SWIFT")) return simulateSwift(t, railMessageId, attempt);
        return simulateChips(t, railMessageId, attempt);
    }

    private RailResult simulateFedwire(TransferDocument t, String railMessageId, int attempt) {

        if (t.getAmount() == null) {
            return new RailResult("NACK", "RJCT_MISSING_AMOUNT", "Amount missing", attempt);
        }

        if (t.getAmount().compareTo(fedwireMaxAmount) > 0) {
            return new RailResult("NACK", "RJCT_LIMIT_EXCEEDED", "Fedwire limit exceeded", attempt);
        }

        if (hasMissingPartyFields(t)) {
            return new RailResult("NACK", "RJCT_PARTY_MISSING", "Sender or receiver fields missing", attempt);
        }

        String deterministic = lastHex(railMessageId);

        if (attempt == 1 && deterministic.equals("a")) {
            return new RailResult("NACK", "TIMEOUT", "Fedwire transient timeout", attempt);
        }

        if (deterministic.equals("f")) {
            return new RailResult("NACK", "RJCT_FORMAT", "Fedwire format reject", attempt);
        }

        return new RailResult("ACK", "SETTLED_FDW", "Fedwire accepted and settled", attempt);
    }

    private RailResult simulateSwift(TransferDocument t, String railMessageId, int attempt) {

        if (hasMissingPartyFields(t)) {
            return new RailResult("NACK", "RJCT_PARTY_MISSING", "Sender or receiver fields missing", attempt);
        }

        String deterministic = lastHex(railMessageId);

        if (attempt == 1 && deterministic.equals("b")) {
            return new RailResult("NACK", "TEMP_UNAVAILABLE", "Swift temporary unavailable", attempt);
        }

        if (deterministic.equals("e")) {
            return new RailResult("NACK", "RJCT_COMPLIANCE", "Swift compliance reject", attempt);
        }

        return new RailResult("ACK", "SETTLED_SWT", "Swift accepted and settled", attempt);
    }

    private RailResult simulateChips(TransferDocument t, String railMessageId, int attempt) {

        if (hasMissingPartyFields(t)) {
            return new RailResult("NACK", "RJCT_PARTY_MISSING", "Sender or receiver fields missing", attempt);
        }

        String deterministic = lastHex(railMessageId);

        if (attempt == 1 && deterministic.equals("c")) {
            return new RailResult("NACK", "TIMEOUT", "Chips transient timeout", attempt);
        }

        if (deterministic.equals("d")) {
            return new RailResult("NACK", "RJCT_NETWORK", "Chips network reject", attempt);
        }

        return new RailResult("ACK", "SETTLED_CHP", "Chips accepted and settled", attempt);
    }

    private boolean hasMissingPartyFields(TransferDocument t) {
        if (t.getFromAccount() == null || t.getToAccount() == null) return true;
        if (safe(t.getFromAccount().getAccountNumber()).isEmpty()) return true;
        if (safe(t.getToAccount().getAccountNumber()).isEmpty()) return true;
        if (safe(t.getFromAccount().getRoutingNumber()).isEmpty()) return true;
        if (safe(t.getToAccount().getRoutingNumber()).isEmpty()) return true;
        return false;
    }

    private Map<String, Object> buildFedwireStyleMessage(TransferDocument t, String railMessageId) {

        Map<String, Object> msg = new LinkedHashMap<>();
        msg.put("railMessageId", railMessageId);
        msg.put("rail", safe(t.getRail()).toUpperCase());
        msg.put("messageType", "FEDWIRE_FUNDS_TRANSFER");
        msg.put("businessFunctionCode", "CTR");
        msg.put("amount", Optional.ofNullable(t.getAmount()).map(a -> a.toPlainString()).orElse(null));
        msg.put("currency", safe(t.getCurrency()).toUpperCase());

        msg.put("senderAba", t.getFromAccount() == null ? null : safe(t.getFromAccount().getRoutingNumber()));
        msg.put("receiverAba", t.getToAccount() == null ? null : safe(t.getToAccount().getRoutingNumber()));
        msg.put("senderAccount", t.getFromAccount() == null ? null : safe(t.getFromAccount().getAccountNumber()));
        msg.put("receiverAccount", t.getToAccount() == null ? null : safe(t.getToAccount().getAccountNumber()));
        msg.put("createdTime", Instant.now().toString());
        return msg;
    }

    private void updateRailMessageOnly(String transferId, String railMessageId, Map<String, Object> railMessage) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("railMessageId", railMessageId)
                .set("railMessage", railMessage)
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private void settleTransfer(String transferId, String settlementCode, String detail, int attempts) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("status", "SETTLED")
                .set("statusReason", null)
                .set("ackStatus", "ACK")
                .set("settlementCode", settlementCode)
                .set("settlementDetail", detail)
                .set("attemptCount", attempts)
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private void failTransfer(String transferId, String settlementCode, String detail) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("status", "FAILED")
                .set("ackStatus", "NACK")
                .set("settlementCode", settlementCode)
                .set("settlementDetail", detail)
                .set("updatedAt", Instant.now());
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private void publishSettled(String transferId, String rail, String railMessageId, String settlementCode, int attempts) throws Exception {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("eventType", "TRANSFER_SETTLED");
        e.put("transferId", transferId);
        e.put("rail", rail);
        e.put("railMessageId", railMessageId);
        e.put("ackStatus", "ACK");
        e.put("settlementCode", settlementCode);
        e.put("attemptCount", attempts);
        e.put("eventTime", Instant.now().toString());
        kafkaTemplate.send(settledTopic, transferId, objectMapper.writeValueAsString(e));
    }

    private void publishFailed(String transferId, String rail, String settlementCode, String detail) throws Exception {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("eventType", "TRANSFER_FAILED");
        e.put("transferId", transferId);
        e.put("rail", rail);
        e.put("ackStatus", "NACK");
        e.put("settlementCode", settlementCode);
        e.put("settlementDetail", detail);
        e.put("eventTime", Instant.now().toString());
        kafkaTemplate.send(failedTopic, transferId, objectMapper.writeValueAsString(e));
    }

    private boolean isFinalState(String status) {
        String s = safe(status).toUpperCase();
        return s.equals("SETTLED") || s.equals("FAILED") || s.equals("POSTED");
    }

    private boolean isRetryable(String settlementCode) {
        String c = safe(settlementCode).toUpperCase();
        return c.equals("TIMEOUT") || c.equals("TEMP_UNAVAILABLE");
    }

    private String safe(String s) {
        return s == null ? "" : s.trim();
    }

    private String lastHex(String value) {
        if (value == null || value.isEmpty()) return "0";
        char ch = Character.toLowerCase(value.charAt(value.length() - 1));
        if (ch >= '0' && ch <= '9') return String.valueOf(ch);
        if (ch >= 'a' && ch <= 'f') return String.valueOf(ch);
        return "0";
    }

    private static class RailResult {
        final String ackStatus;
        final String settlementCode;
        final String detail;
        final int attempts;

        RailResult(String ackStatus, String settlementCode, String detail, int attempts) {
            this.ackStatus = ackStatus;
            this.settlementCode = settlementCode;
            this.detail = detail;
            this.attempts = attempts;
        }
    }
}
