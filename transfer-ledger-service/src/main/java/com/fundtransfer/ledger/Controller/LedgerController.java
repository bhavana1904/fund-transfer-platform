package com.fundtransfer.ledger.Controller;



import com.fundtransfer.ledger.db.LedgerEntryDocument;
import com.fundtransfer.ledger.db.LedgerRepository;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/ledger")
public class LedgerController {

    private final LedgerRepository ledgerRepo;

    public LedgerController(LedgerRepository ledgerRepo) {
        this.ledgerRepo = ledgerRepo;
    }

    @GetMapping("/{transferId}")
    public Map<String, Object> getLedgerByTransfer(@PathVariable String transferId) {

        List<LedgerEntryDocument> entries = ledgerRepo.findByTransferId(transferId);

        BigDecimal debitTotal = BigDecimal.ZERO;
        BigDecimal creditTotal = BigDecimal.ZERO;

        for (LedgerEntryDocument e : entries) {
            if ("DEBIT".equalsIgnoreCase(e.getEntryType())) {
                debitTotal = debitTotal.add(e.getAmount());
            }
            if ("CREDIT".equalsIgnoreCase(e.getEntryType())) {
                creditTotal = creditTotal.add(e.getAmount());
            }
        }

        Map<String, Object> response = new HashMap<>();
        response.put("transferId", transferId);
        response.put("entries", entries);
        response.put("debitTotal", debitTotal);
        response.put("creditTotal", creditTotal);
        response.put("balanced", debitTotal.compareTo(creditTotal) == 0);

        return response;
    }
}

