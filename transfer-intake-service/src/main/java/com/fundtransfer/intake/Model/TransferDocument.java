package com.fundtransfer.intake.Model;




import java.math.BigDecimal;
import java.time.Instant;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "transfers")
@CompoundIndex(name = "ux_client_idem", def = "{'clientId': 1, 'idempotencyKey': 1}", unique = true)
public class TransferDocument {

    @Id
    private String transferId;

    private String clientId;
    private String idempotencyKey;

    private BigDecimal amount;
    private String currency;
    private String geography;

    private AccountDocument fromAccount;
    private AccountDocument toAccount;
    private String purpose;

    private String status;
    private String statusReason;

    private Instant createdAt;
    private Instant updatedAt;

    public static class AccountDocument {
        private String accountNumber;
        private String routingNumber;
        private String name;

        public String getAccountNumber() { return accountNumber; }
        public void setAccountNumber(String accountNumber) { this.accountNumber = accountNumber; }

        public String getRoutingNumber() { return routingNumber; }
        public void setRoutingNumber(String routingNumber) { this.routingNumber = routingNumber; }

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
    }

    public String getTransferId() { return transferId; }
    public void setTransferId(String transferId) { this.transferId = transferId; }

    public String getClientId() { return clientId; }
    public void setClientId(String clientId) { this.clientId = clientId; }

    public String getIdempotencyKey() { return idempotencyKey; }
    public void setIdempotencyKey(String idempotencyKey) { this.idempotencyKey = idempotencyKey; }

    public BigDecimal getAmount() { return amount; }
    public void setAmount(BigDecimal amount) { this.amount = amount; }

    public String getCurrency() { return currency; }
    public void setCurrency(String currency) { this.currency = currency; }

    public String getGeography() { return geography; }
    public void setGeography(String geography) { this.geography = geography; }

    public AccountDocument getFromAccount() { return fromAccount; }
    public void setFromAccount(AccountDocument fromAccount) { this.fromAccount = fromAccount; }

    public AccountDocument getToAccount() { return toAccount; }
    public void setToAccount(AccountDocument toAccount) { this.toAccount = toAccount; }

    public String getPurpose() { return purpose; }
    public void setPurpose(String purpose) { this.purpose = purpose; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public String getStatusReason() { return statusReason; }
    public void setStatusReason(String statusReason) { this.statusReason = statusReason; }

    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }

    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
