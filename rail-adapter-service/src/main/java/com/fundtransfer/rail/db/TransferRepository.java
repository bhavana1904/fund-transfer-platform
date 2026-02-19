package com.fundtransfer.rail.db;

import org.springframework.data.mongodb.repository.MongoRepository;

public interface TransferRepository extends MongoRepository<TransferDocument, String> {}
