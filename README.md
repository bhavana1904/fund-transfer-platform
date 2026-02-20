# Event-Driven Fund Transfer Platform

## Overview

This project is a simulation of an enterprise-grade payment orchestration platform built using Spring Boot microservices and Apache Kafka.

The system processes fund transfers through validation, routing, rail execution, ledger posting, and daily reconciliation.

It demonstrates real-world banking concepts such as:

- Event-driven architecture
- Payment rail routing (FEDWIRE, CHIPS, SWIFT)
- Settlement simulation with ACK/NACK
- Double-entry accounting
- Reconciliation reporting
- Idempotent APIs

---

## Architecture

The platform consists of 5 microservices:

1. Transfer Intake Service  
2. Validation Service  
3. Routing Service  
4. Rail Adapter Service  
5. Transfer Ledger Service  

Infrastructure components:

- Apache Kafka (event bus)
- MongoDB (data persistence)
- Docker (containerization)

---

## End-to-End Flow

1. Client sends transfer request to Intake Service
2. Intake persists transfer and publishes `transfer.initiated`
3. Validation validates business rules
4. Routing determines payment rail
5. Rail Adapter simulates settlement and publishes result
6. Ledger posts debit and credit entries
7. Reconciliation aggregates daily totals

Event flow:

transfer.initiated  
→ transfer.validated  
→ transfer.routed  
→ transfer.settled  
→ transfer.posted  

---

## Payment Rail Logic

Routing decisions:

- USD domestic high-value transfers → FEDWIRE
- USD domestic low-value transfers → CHIPS
- Cross-border transfers → SWIFT

Rail Adapter simulates:
- Message creation
- Settlement ACK/NACK
- Retry logic
- Settlement codes

---

## Double-Entry Ledger

On successful settlement:

- Debit sender account
- Credit receiver account
- Create two ledger entries
- Mark transfer as POSTED

Accounting integrity rule:

Total Debit = Total Credit

---

## Reconciliation Endpoint

Daily reconciliation report:

GET /recon/daily?date=YYYY-MM-DD

Returns:

- Total debit
- Total credit
- Posted count
- Failed count
- Per-rail breakdown
- Exception list
- Balanced flag

---

## Running the Application (Local)

1. Start MongoDB and Kafka
2. Start all microservices
3. Create transfer via:

POST http://localhost:8080/transfers

4. Check transfer status:

GET http://localhost:8080/transfers/{transferId}

5. View ledger:

GET http://localhost:8084/ledger/{transferId}

6. Run reconciliation:

GET http://localhost:8084/recon/daily?date=YYYY-MM-DD

---

## Technologies Used

- Java 17
- Spring Boot
- Spring Kafka
- MongoDB
- Apache Kafka
- Docker
- Maven

---

## Key Features

- Event-driven microservices
- Idempotent transfer creation
- Business validation logic
- Dynamic rail routing
- Settlement simulation
- Retry handling
- Double-entry accounting
- Daily reconciliation reporting

---

## Future Enhancements

- OAuth2 security
- Distributed tracing
- Circuit breaker pattern
- Outbox pattern
- ISO 20022 message simulation
- Kubernetes deployment

---

## Author

Fund Transfer Payment Orchestration Platform
Enterprise Architecture Simulation Project
