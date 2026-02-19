package com.fundtransfer.ledger.db;



import java.util.List;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface LedgerRepository extends MongoRepository<LedgerEntryDocument, String> {
    List<LedgerEntryDocument> findByTransferId(String transferId);
    boolean existsByTransferId(String transferId);
}
