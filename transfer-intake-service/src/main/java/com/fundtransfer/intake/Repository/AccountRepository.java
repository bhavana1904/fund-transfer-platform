package com.fundtransfer.intake.Repository;



import com.fundtransfer.intake.Model.AccountDocument;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface AccountRepository extends MongoRepository<AccountDocument, String> {}

