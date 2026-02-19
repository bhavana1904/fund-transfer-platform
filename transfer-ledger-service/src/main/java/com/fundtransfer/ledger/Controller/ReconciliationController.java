package com.fundtransfer.ledger.Controller;



import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.*;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/recon")
public class ReconciliationController {

    private final MongoTemplate mongoTemplate;

    private static final ZoneId BUSINESS_ZONE = ZoneId.of("America/Chicago");

    public ReconciliationController(MongoTemplate mongoTemplate) {
        this.mongoTemplate = mongoTemplate;
    }

    @GetMapping("/daily")
    public Map<String, Object> daily(@RequestParam String date) {

        LocalDate day = LocalDate.parse(date);
        Instant start = day.atStartOfDay(BUSINESS_ZONE).toInstant();
        Instant end = day.plusDays(1).atStartOfDay(BUSINESS_ZONE).toInstant();

        // 1) Load transfers posted or failed during the day
        Query transferQ = new Query(new Criteria().orOperator(
                Criteria.where("postedAt").gte(start).lt(end),
                Criteria.where("updatedAt").gte(start).lt(end).and("status").is("FAILED")
        ));

        List<Map> transfers = mongoTemplate.find(transferQ, Map.class, "transfers");

        // Index transfers by id
        Map<String, Map> transferById = new HashMap<>();
        for (Map t : transfers) {
            Object id = t.get("_id");
            if (id != null) transferById.put(id.toString(), t);
        }

        // 2) Load ledger entries for the day
        Query ledgerQ = new Query(Criteria.where("createdAt").gte(start).lt(end));
        List<Map> entries = mongoTemplate.find(ledgerQ, Map.class, "ledger_entries");

        // Group ledger totals per transferId
        Map<String, Totals> totalsByTransfer = new HashMap<>();
        for (Map e : entries) {
            String transferId = safeStr(e.get("transferId"));
            if (transferId.isEmpty()) continue;

            BigDecimal amt = toBigDecimal(e.get("amount"));
            String type = safeStr(e.get("entryType")).toUpperCase();

            Totals t = totalsByTransfer.computeIfAbsent(transferId, k -> new Totals());
            if (type.equals("DEBIT")) t.debit = t.debit.add(amt);
            if (type.equals("CREDIT")) t.credit = t.credit.add(amt);
            t.entryCount++;
        }

        // 3) Aggregate by rail
        Map<String, RailSummary> byRail = new LinkedHashMap<>();
        List<Map<String, Object>> exceptions = new ArrayList<>();

        int postedCount = 0;
        int failedCount = 0;

        for (Map transfer : transfers) {

            String transferId = safeStr(transfer.get("_id"));
            String status = safeStr(transfer.get("status")).toUpperCase();
            String rail = safeStr(transfer.get("rail")).toUpperCase();
            if (rail.isEmpty()) rail = "UNKNOWN";

            RailSummary railSummary = byRail.computeIfAbsent(rail, k -> new RailSummary());

            if (status.equals("POSTED")) {
                postedCount++;
                railSummary.postedCount++;
            } else if (status.equals("FAILED")) {
                failedCount++;
                railSummary.failedCount++;
            }

            Totals t = totalsByTransfer.getOrDefault(transferId, new Totals());

            railSummary.totalDebit = railSummary.totalDebit.add(t.debit);
            railSummary.totalCredit = railSummary.totalCredit.add(t.credit);

            boolean balanced = t.debit.compareTo(t.credit) == 0;

            // Exception rules
            if (status.equals("POSTED")) {
                if (!balanced || t.entryCount < 2) {
                    exceptions.add(exceptionRow(transferId, rail, status, t, "POSTED_TRANSFER_NOT_BALANCED_OR_MISSING_ENTRIES"));
                }
            }

            if (status.equals("FAILED")) {
                // Failed transfers should normally have no ledger entries
                if (t.entryCount > 0) {
                    exceptions.add(exceptionRow(transferId, rail, status, t, "FAILED_TRANSFER_HAS_LEDGER_ENTRIES"));
                }
            }
        }

        // 4) Compute overall totals and balanced flag
        BigDecimal totalDebit = BigDecimal.ZERO;
        BigDecimal totalCredit = BigDecimal.ZERO;
        for (RailSummary rs : byRail.values()) {
            totalDebit = totalDebit.add(rs.totalDebit);
            totalCredit = totalCredit.add(rs.totalCredit);
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("date", date);
        response.put("timezone", BUSINESS_ZONE.toString());
        response.put("postedCount", postedCount);
        response.put("failedCount", failedCount);
        response.put("totalDebit", totalDebit);
        response.put("totalCredit", totalCredit);
        response.put("balanced", totalDebit.compareTo(totalCredit) == 0);
        response.put("byRail", byRail);
        response.put("exceptions", exceptions);

        return response;
    }

    private Map<String, Object> exceptionRow(String transferId, String rail, String status, Totals t, String reason) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("transferId", transferId);
        m.put("rail", rail);
        m.put("status", status);
        m.put("debit", t.debit);
        m.put("credit", t.credit);
        m.put("entryCount", t.entryCount);
        m.put("reason", reason);
        return m;
    }

    private String safeStr(Object o) {
        return o == null ? "" : o.toString().trim();
    }

    private BigDecimal toBigDecimal(Object o) {
        if (o == null) return BigDecimal.ZERO;
        try {
            return new BigDecimal(o.toString());
        } catch (Exception ex) {
            return BigDecimal.ZERO;
        }
    }

    private static class Totals {
        BigDecimal debit = BigDecimal.ZERO;
        BigDecimal credit = BigDecimal.ZERO;
        int entryCount = 0;
    }

    public static class RailSummary {
        public int postedCount = 0;
        public int failedCount = 0;
        public BigDecimal totalDebit = BigDecimal.ZERO;
        public BigDecimal totalCredit = BigDecimal.ZERO;

        public boolean isBalanced() {
            return totalDebit.compareTo(totalCredit) == 0;
        }
    }
}

