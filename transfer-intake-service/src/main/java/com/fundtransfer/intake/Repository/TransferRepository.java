package com.fundtransfer.intake.Repository;


import java.util.Optional;

import com.fundtransfer.intake.Model.TransferDocument;
import org.springframework.data.mongodb.repository.MongoRepository;


public interface TransferRepository extends MongoRepository<TransferDocument, String> {
    Optional<TransferDocument> findByClientIdAndIdempotencyKey(String clientId, String idempotencyKey);
}