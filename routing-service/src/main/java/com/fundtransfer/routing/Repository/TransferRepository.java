package com.fundtransfer.routing.Repository;

import com.fundtransfer.routing.Model.TransferDocument;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface TransferRepository extends MongoRepository<TransferDocument, String> {}
