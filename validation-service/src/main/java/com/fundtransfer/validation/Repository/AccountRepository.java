package com.fundtransfer.validation.Repository;

import com.fundtransfer.validation.Model.AccountDocument;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface AccountRepository extends MongoRepository<AccountDocument, String> {
}