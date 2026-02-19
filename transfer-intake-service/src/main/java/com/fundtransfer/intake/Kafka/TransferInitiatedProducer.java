package com.fundtransfer.intake.Kafka;



import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.LinkedHashMap;
import java.util.Map;

import com.fundtransfer.intake.Model.TransferDocument;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class TransferInitiatedProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String topic;

    public TransferInitiatedProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.transferInitiated}") String topic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.topic = topic;
    }

    public void publish(TransferDocument t) {
        try {
            Map<String, Object> event = new LinkedHashMap<>();
            event.put("eventType", "TRANSFER_INITIATED");
            event.put("transferId", t.getTransferId());
            event.put("clientId", t.getClientId());
            event.put("idempotencyKey", t.getIdempotencyKey());
            event.put("amount", t.getAmount().toPlainString());
            event.put("currency", t.getCurrency());
            event.put("geography", t.getGeography());
            event.put("purpose", t.getPurpose());

            event.put("fromAccount", Map.of(
                    "accountNumber", t.getFromAccount().getAccountNumber(),
                    "routingNumber", t.getFromAccount().getRoutingNumber(),
                    "name", t.getFromAccount().getName()
            ));

            event.put("toAccount", Map.of(
                    "accountNumber", t.getToAccount().getAccountNumber(),
                    "routingNumber", t.getToAccount().getRoutingNumber(),
                    "name", t.getToAccount().getName()
            ));

            event.put("status", t.getStatus());
            event.put("eventTime", t.getUpdatedAt().toString());

            kafkaTemplate.send(topic, t.getTransferId(), objectMapper.writeValueAsString(event));
        } catch (Exception e) {
            throw new RuntimeException("Failed to publish transfer.initiated", e);
        }
    }
}
