package com.fundtransfer.validation.Repository;



import com.fundtransfer.validation.Model.TransferDocument;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface TransferRepository extends MongoRepository<TransferDocument, String> {}