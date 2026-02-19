package com.fundtransfer.routing.Service;



import com.fasterxml.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import com.fundtransfer.routing.Model.TransferDocument;
import com.fundtransfer.routing.Repository.TransferRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class RoutingListener {

    private final TransferRepository transferRepo;
    private final MongoTemplate mongoTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    private final String routedTopic;
    private final String rejectedTopic;

    private final BigDecimal highValueThreshold;

    public RoutingListener(
            TransferRepository transferRepo,
            MongoTemplate mongoTemplate,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.routed}") String routedTopic,
            @Value("${app.kafka.topics.rejected}") String rejectedTopic,
            @Value("${appRouting.highValueThreshold}") BigDecimal highValueThreshold
    ) {
        this.transferRepo = transferRepo;
        this.mongoTemplate = mongoTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.routedTopic = routedTopic;
        this.rejectedTopic = rejectedTopic;
        this.highValueThreshold = highValueThreshold;
    }

    @KafkaListener(topics = "${app.kafka.topics.validated}")
    public void onValidated(String message) throws Exception {

        Map<String, Object> event = objectMapper.readValue(message, Map.class);
        String transferId = (String) event.get("transferId");

        TransferDocument t = transferRepo.findById(transferId)
                .orElseThrow(() -> new IllegalArgumentException("Transfer not found: " + transferId));

        RoutingDecision decision = decideRail(t);

        if (!decision.routable) {
            updateRoutingOnly(transferId, null, null, "REJECTED", decision.reason);
            kafkaTemplate.send(rejectedTopic, transferId, message);
            return;
        }

        updateRoutingOnly(transferId, decision.rail, decision.routeReason, "ROUTED", null);

        Map<String, Object> routedEvent = new LinkedHashMap<>();
        routedEvent.put("eventType", "TRANSFER_ROUTED");
        routedEvent.put("transferId", transferId);
        routedEvent.put("rail", decision.rail);
        routedEvent.put("routeReason", decision.routeReason);
        routedEvent.put("eventTime", Instant.now().toString());

        kafkaTemplate.send(routedTopic, transferId, objectMapper.writeValueAsString(routedEvent));
    }

    private RoutingDecision decideRail(TransferDocument t) {

        String geo = safeUpper(t.getGeography());
        String ccy = safeUpper(t.getCurrency());
        BigDecimal amt = t.getAmount();

        if (amt == null) return RoutingDecision.notRoutable("MISSING_AMOUNT");
        if (ccy.isEmpty()) return RoutingDecision.notRoutable("MISSING_CURRENCY");
        if (geo.isEmpty()) return RoutingDecision.notRoutable("MISSING_GEOGRAPHY");

        boolean isCrossBorder = geo.equals("CROSSBORDER");
        boolean isDomestic = geo.equals("DOMESTIC");

        if (!isDomestic && !isCrossBorder) {
            return RoutingDecision.notRoutable("UNSUPPORTED_GEOGRAPHY");
        }

        if (isCrossBorder) {
            return RoutingDecision.routable("SWIFT", "Cross border transfer routes to SWIFT");
        }

        if (!ccy.equals("USD")) {
            return RoutingDecision.notRoutable("UNSUPPORTED_CURRENCY_FOR_DOMESTIC");
        }

        if (amt.compareTo(highValueThreshold) > 0) {
            return RoutingDecision.routable("FEDWIRE", "USD domestic high value routes to Fedwire");
        }

        return RoutingDecision.routable("CHIPS", "USD domestic low value routes to CHIPS");
    }

    private void updateRoutingOnly(String transferId, String rail, String routeReason, String status, String statusReason) {
        Query q = new Query(Criteria.where("_id").is(transferId));
        Update u = new Update()
                .set("updatedAt", Instant.now())
                .set("status", status)
                .set("statusReason", statusReason)
                .set("rail", rail)
                .set("routeReason", routeReason);
        mongoTemplate.updateFirst(q, u, "transfers");
    }

    private String safeUpper(String s) {
        return s == null ? "" : s.trim().toUpperCase();
    }

    private static class RoutingDecision {
        final boolean routable;
        final String rail;
        final String routeReason;
        final String reason;

        private RoutingDecision(boolean routable, String rail, String routeReason, String reason) {
            this.routable = routable;
            this.rail = rail;
            this.routeReason = routeReason;
            this.reason = reason;
        }

        static RoutingDecision routable(String rail, String routeReason) {
            return new RoutingDecision(true, rail, routeReason, null);
        }

        static RoutingDecision notRoutable(String reason) {
            return new RoutingDecision(false, null, null, reason);
        }
    }
}
