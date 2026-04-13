# Standard Operating Procedure (SOP)
## High-Volume SMS Processing Platform with Go Microservices and Kafka

**Document Version:** 2.0  
**Owner:** Backend Engineering / Platform Operations  
**Last Updated:** 2026-04-13  
**Status:** Active  

---

# 1. Purpose

This SOP defines the standard architecture, operational process, and engineering practices for building and maintaining a high-volume SMS processing platform using **Go microservices**, **Apache Kafka**, and a **durable relational database**.

The purpose of this platform is to ensure that SMS requests are:

- accepted reliably,
- persisted safely,
- processed asynchronously,
- delivered efficiently,
- tracked throughout their lifecycle,
- retried intelligently when transient failures occur,
- and monitored end to end.

This SOP is intended to support a production-grade system capable of handling **thousands of SMS requests per minute or more** with strong reliability, observability, and operational discipline.

---

# 2. Scope

This procedure applies to:

- Backend Engineers
- Platform Engineers
- DevOps / SRE
- QA Engineers
- Technical Leads
- Operations / On-Call Teams

This SOP covers:

- API intake
- Validation
- Idempotency
- Persistence
- Kafka publishing and consumption
- SMS dispatch
- Delivery callbacks
- Retry policies
- Dead-letter handling
- Monitoring and alerting
- Incident response
- Deployment and recovery procedures

---

# 3. System Objectives

The SMS platform must satisfy the following objectives:

1. **No accepted message is lost**
2. **Every accepted request is traceable**
3. **The intake layer responds quickly**
4. **The dispatch layer is horizontally scalable**
5. **Transient failures are retried safely**
6. **Permanent failures are classified correctly**
7. **The system remains observable under load**
8. **Duplicate processing is controlled via idempotency**
9. **Operational recovery is possible without manual guesswork**

---

# 4. Architecture Overview

The platform should be implemented as a set of independent microservices written in **Go**, following a clear separation of responsibilities.

## 4.1 Core Services

### 4.1.1 sms-api
Responsible for:

- receiving inbound SMS requests over HTTPS
- authenticating callers
- validating request schema
- generating correlation identifiers
- forwarding requests to the intake layer

### 4.1.2 sms-intake
Responsible for:

- validating business rules
- enforcing idempotency
- persisting messages to PostgreSQL
- publishing accepted messages to Kafka

### 4.1.3 sms-dispatcher
Responsible for:

- consuming messages from Kafka
- calling the external SMS provider
- recording provider responses
- updating message status in the database

### 4.1.4 sms-callback
Responsible for:

- receiving provider delivery receipts
- validating provider callbacks
- mapping provider statuses to internal statuses
- updating final message state

### 4.1.5 sms-retry-worker
Responsible for:

- identifying retryable failures
- re-publishing messages for retry
- enforcing retry limits and backoff policies

### 4.1.6 sms-monitor
Responsible for:

- exposing operational metrics
- aggregating delivery and failure trends
- feeding dashboards and alerting systems

---

# 5. Recommended Technology Stack

## 5.1 Backend
- **Go** for all application services

## 5.2 Messaging
- **Apache Kafka** for asynchronous event transport
- Recommended with:
  - replication factor >= 3
  - acks=all
  - idempotent producer enabled where applicable

## 5.3 Database
- **PostgreSQL** for durable persistence and auditing

## 5.4 Optional Supporting Components
- **Redis** for rate limiting, short-lived locks, or ephemeral coordination
- **Prometheus** for metrics
- **Grafana** for dashboards
- **OpenTelemetry** for tracing
- **Loki / ELK / Cloud logging** for centralized logs
- **Docker + Kubernetes** for orchestration

---

# 6. Key Architectural Principles

## 6.1 Durability Before Delivery
A message must never be considered accepted unless it has been durably stored in PostgreSQL.

## 6.2 Asynchronous Dispatch
The API layer must not wait for actual SMS delivery before replying.

## 6.3 At-Least-Once Processing
Kafka and worker processing should be designed around **at-least-once delivery semantics**, with idempotency safeguards in application logic.

## 6.4 Idempotent State Transitions
Repeated processing of the same logical message must not produce inconsistent downstream state.

## 6.5 Clear Lifecycle Tracking
Every message must move through a clearly defined internal state machine.

## 6.6 Horizontal Scalability
Dispatchers and stateless services must be scalable by increasing replica count.

## 6.7 Backpressure Awareness
Kafka lag, provider throughput limits, and database saturation must be monitored and controlled.

## 6.8 Observability by Default
Every service must emit structured logs, metrics, and traces.

---

# 7. High-Level Message Lifecycle

1. Client sends request to `sms-api`
2. `sms-api` authenticates and validates request format
3. `sms-intake` validates business rules and idempotency
4. Message is stored in PostgreSQL with status `received`
5. Message is published to Kafka topic `sms.accepted`
6. `sms-dispatcher` consumes from Kafka
7. Dispatcher sends SMS to provider
8. Message status becomes `submitted` or `provider_accepted`
9. Provider eventually sends callback to `sms-callback`
10. Internal status is updated to `delivered`, `failed`, or another terminal state
11. `sms-retry-worker` handles retryable failures

---

# 8. Kafka Design

## 8.1 Recommended Topics

### `sms.accepted`
Contains newly accepted messages ready for dispatch.

### `sms.retry`
Contains messages scheduled for retry after transient failures.

### `sms.status-updates`
Contains asynchronous status transitions for downstream consumers, analytics, or audit pipelines.

### `sms.dead-letter`
Contains messages that exceeded retry thresholds or failed irrecoverably in the processing pipeline.

---

## 8.2 Partition Strategy

Partition strategy should be chosen deliberately.

### Recommended options:
- by `client_id` when per-client ordering matters
- by `recipient_phone` when ordering by destination matters
- by `message_id` only when even distribution is more important than group ordering

The chosen partition key must align with business and delivery requirements.

---

## 8.3 Producer Guidelines

Kafka producers should:

- use `acks=all`
- enable idempotent producer mode when supported
- set proper retries
- use compression where beneficial
- publish only after database persistence is confirmed

---

## 8.4 Consumer Guidelines

Kafka consumers should:

- process records in bounded worker pools
- commit offsets only after successful application processing
- avoid committing offsets before DB state is updated
- handle rebalances safely
- support graceful shutdown

---

# 9. Data Model

## 9.1 Primary Table: `sms_messages`

Recommended fields:

- `id` (UUID or ULID)
- `external_id`
- `correlation_id`
- `client_id`
- `recipient_phone`
- `sender_id`
- `message_body`
- `status`
- `provider_name`
- `provider_message_id`
- `retry_count`
- `error_code`
- `error_message`
- `accepted_at`
- `submitted_at`
- `delivered_at`
- `created_at`
- `updated_at`

---

## 9.2 Status History Table: `sms_status_history`

Recommended fields:

- `id`
- `message_id`
- `old_status`
- `new_status`
- `reason`
- `provider_payload`
- `created_at`

This table is required for auditing and troubleshooting.

---

## 9.3 Idempotency Table (Optional but Recommended)

A dedicated table or unique index should enforce idempotency using one of the following:

- client-supplied request id
- external message id
- hash of normalized business payload
- correlation id + client id combination

---

# 10. Standard Internal Status Model

Recommended internal statuses:

- `received`
- `validated`
- `queued`
- `submitted`
- `provider_accepted`
- `delivered`
- `failed`
- `retry_pending`
- `dead_lettered`
- `cancelled`

Statuses should be controlled by explicit transition rules.

---

# 11. Intake Procedure

## 11.1 Authentication
Validate caller identity using one of:

- API key
- JWT
- HMAC signature
- internal mTLS

## 11.2 Schema Validation
Validate:

- recipient phone format
- message length
- required tenant/client identifiers
- sender rules
- request size
- duplicate request identifiers

## 11.3 Business Validation
Validate:

- allowed destination rules
- rate-limit rules
- campaign constraints
- blacklist / suppression logic if applicable

## 11.4 Correlation
Generate:

- `request_id`
- `correlation_id`
- `trace_id`

These identifiers must be propagated throughout the system.

## 11.5 Persistence
Insert the message into PostgreSQL with status `received`.

### Critical Rule:
The system must **never publish to Kafka before the DB write succeeds**.

## 11.6 Kafka Publish
Publish a message to topic `sms.accepted`.

Recommended payload:

```json
{
  "message_id": "sms_12345",
  "client_id": "client_001",
  "correlation_id": "corr_98765",
  "recipient_phone": "+18095551234",
  "provider": "primary_sms_provider",
  "accepted_at": "2026-04-13T12:00:00Z"
}
```

## 11.7 Response
Return:

- `202 Accepted`
- internal `message_id`
- `correlation_id`

The API should not wait for actual dispatch or provider confirmation.

---

# 12. Dispatcher Procedure

## 12.1 Kafka Consumption
The dispatcher reads records from:

- `sms.accepted`
- optionally `sms.retry`

## 12.2 Pre-Send Checks
Before sending:

- confirm record still exists in DB
- confirm status is eligible for sending
- ensure message is not already delivered or terminal
- enforce retry and idempotency logic

## 12.3 Provider Call
Send SMS using:

- HTTP API
- timeout controls
- connection pooling
- circuit breakers where appropriate

## 12.4 Response Classification

### Success
If provider accepts the request:

- store provider message id
- update status to `submitted` or `provider_accepted`
- store timestamps and provider metadata

### Transient Failure
Examples:

- network timeout
- provider 5xx
- provider rate limiting
- temporary upstream failure

Action:

- update status to `retry_pending`
- publish to retry workflow

### Permanent Failure
Examples:

- invalid phone number
- sender not authorized
- malformed request
- provider permanent rejection

Action:

- update status to `failed`
- do not retry

## 12.5 Offset Commit Rule
Kafka offset must only be committed after:

- DB update succeeds
- any required downstream state is safely persisted

---

# 13. Callback Procedure

## 13.1 Endpoint Security
Provider callbacks must be validated using:

- source IP allowlist where feasible
- provider signature validation
- shared secret verification

## 13.2 Payload Validation
Validate callback fields before any DB update.

## 13.3 Status Mapping
Map provider statuses to internal statuses.

Example:

- provider `accepted` -> internal `provider_accepted`
- provider `sent` -> internal `submitted`
- provider `delivered` -> internal `delivered`
- provider `undeliverable` -> internal `failed`

## 13.4 State Update
Update:

- current status
- delivered timestamp
- provider error codes
- provider metadata

## 13.5 History Write
Insert a row into `sms_status_history`.

---

# 14. Retry Procedure

## 14.1 Retry Eligibility
Retry only transient failures.

Retryable conditions include:

- network timeout
- Kafka-to-provider connectivity issue
- temporary provider outage
- rate limit exceeded
- provider internal server error

Do not retry permanent failures.

---

## 14.2 Retry Policy
Recommended retry schedule:

- attempt 1: immediate or near-immediate
- attempt 2: 30 seconds
- attempt 3: 2 minutes
- attempt 4: 10 minutes
- attempt 5: 30 minutes

Use **exponential backoff with jitter** to avoid retry storms.

---

## 14.3 Retry Limit
Maximum retry attempts should be configurable per environment and provider.

Recommended default:
- max retries: 5

---

## 14.4 Dead-Letter Procedure
When retry limit is exceeded:

- mark message as `dead_lettered`
- publish minimal event to `sms.dead-letter`
- trigger operational alert if threshold is exceeded

---

# 15. Reliability Model

## 15.1 Delivery Semantics
This platform is designed around:

- **durable intake**
- **asynchronous dispatch**
- **at-least-once processing**
- **idempotent application behavior**

It should not claim exactly-once delivery to the provider unless the entire provider contract truly supports it.

---

## 15.2 Idempotency Rules
At minimum:

- duplicate inbound requests must not create conflicting rows
- repeated Kafka consumption must not produce duplicate final states
- callback replays must be harmless
- replay jobs must remain safe

---

## 15.3 Outbox Pattern (Recommended Upgrade)
To further strengthen reliability, the team should consider implementing the **Transactional Outbox Pattern**:

1. write accepted message to DB
2. write outbox event in same DB transaction
3. outbox publisher reads pending outbox rows
4. publisher emits to Kafka
5. publisher marks outbox row as published

This reduces the risk of DB/Kafka inconsistency in critical flows.

---

# 16. Scaling Guidelines

## 16.1 Horizontal Scaling
The following services must be horizontally scalable:

- sms-api
- sms-intake
- sms-dispatcher
- sms-callback

## 16.2 Kafka Consumer Scaling
Dispatcher scale is controlled by:

- topic partitions
- consumer group design
- worker concurrency inside each instance

## 16.3 Provider Rate Controls
Respect provider throughput using:

- token bucket limiters
- provider-specific worker pools
- per-client quotas if needed

## 16.4 Database Protection
Protect PostgreSQL by:

- indexing hot queries properly
- avoiding unnecessary writes
- using bulk updates carefully
- separating reporting workloads where needed

---

# 17. Monitoring and Observability

## 17.1 Required Metrics

Track at minimum:

- requests received per second
- accepted requests per second
- Kafka publish failure count
- Kafka consumer lag
- dispatch success rate
- provider acceptance rate
- final delivery rate
- retry count
- dead-letter count
- callback processing latency
- database insert/update latency
- provider response latency

---

## 17.2 Logging Standard

All services must emit structured logs containing:

- timestamp
- service name
- message_id
- correlation_id
- request_id
- client_id
- severity
- error class
- latency

---

## 17.3 Tracing Standard
Use distributed tracing across:

- API intake
- DB persistence
- Kafka publish
- dispatch worker
- provider HTTP call
- callback handler

---

## 17.4 Alerting
Create alerts for:

- Kafka lag above threshold
- provider failure spike
- dead-letter spike
- callback outage
- DB write failure spike
- sharp drop in delivery success rate
- abnormal retry growth

---

# 18. Operational Runbook

## 18.1 Daily Checks
Operations should review:

- Kafka lag
- dispatch throughput
- provider failure rate
- callback health
- retry volume
- dead-letter counts
- DB error rate

## 18.2 Incident Triage Procedure
When delivery issues occur:

1. confirm whether intake is healthy
2. check PostgreSQL health
3. check Kafka broker health and consumer lag
4. check dispatcher logs
5. check provider response rate and error distribution
6. check callback endpoint status
7. review recent deployments
8. throttle or pause traffic if necessary

## 18.3 Escalation Path
- L1: on-call / operations
- L2: backend engineer
- L3: platform engineer / SRE
- L4: technical lead
- L5: SMS provider escalation

---

# 19. Security Procedure

## 19.1 Transport Security
- HTTPS only
- TLS required
- internal services should use secure networking

## 19.2 Secrets Management
Store provider credentials in:

- secret manager
- vault
- encrypted environment store

Never hardcode credentials in code or config files.

## 19.3 Access Control
Restrict access to:

- production DB
- replay tooling
- dead-letter handling tools
- admin endpoints
- internal dashboards with sensitive data

## 19.4 Data Handling
Phone numbers and message contents must be handled according to internal privacy and data retention policies.

---

# 20. Testing Procedure

## 20.1 Required Test Types
Before production release, the system must include:

- unit tests
- integration tests
- Kafka integration tests
- database transaction tests
- retry flow tests
- callback tests
- idempotency tests
- load and stress tests

## 20.2 Load Test Scenarios
Load testing should simulate:

- traffic bursts
- provider slowdown
- transient provider 5xx failures
- delayed callbacks
- duplicate messages
- consumer restarts
- Kafka rebalance events
- partial DB degradation

## 20.3 Acceptance Criteria
The platform must demonstrate:

- accepted messages are persisted
- no silent loss after acceptance
- retries behave correctly
- duplicate events do not create invalid outcomes
- recovery works after service restarts

---

# 21. Deployment Procedure

## 21.1 Pre-Deployment Checklist
Confirm:

- migrations reviewed
- rollback plan prepared
- dashboards updated
- alert rules active
- config values validated
- Kafka topics available
- credentials verified

## 21.2 Deployment Strategy
Recommended:

- rolling deployments
- canary for dispatcher where possible
- monitor lag, errors, and success rate closely

## 21.3 Post-Deployment Validation
Verify:

- new requests are accepted
- rows are written to DB
- messages are published to Kafka
- dispatcher consumes successfully
- callback updates work
- retry volume remains normal

---

# 22. Disaster Recovery and Replay

## 22.1 Database Recovery
PostgreSQL backups must support:

- daily backups minimum
- point-in-time recovery where possible
- regular restore validation

## 22.2 Kafka Recovery
Kafka retention must support enough replay window for operational troubleshooting.

## 22.3 Replay Rules
Replay must only be done through controlled tooling.

Replay process must:

- log operator identity
- log replay criteria
- re-check current state before re-send
- avoid replaying terminally delivered messages

---

# 23. Go Engineering Standards

## 23.1 Service Design
All Go services should:

- expose `/health` endpoint
- expose `/metrics` endpoint
- support graceful shutdown
- use context propagation
- use structured logging
- support timeout and cancellation

## 23.2 Concurrency
Use bounded worker pools rather than unbounded goroutines.

## 23.3 Database Access
Use safe query patterns, transactions where needed, and connection pooling.

## 23.4 Error Handling
Errors must be classified as:

- validation
- transient infrastructure
- provider rejection
- internal application
- persistence error

## 23.5 Configuration
Configuration must be environment-driven and validated on startup.

---

# 24. Example Internal Event Contract

```json
{
  "message_id": "sms_123456",
  "client_id": "client_001",
  "correlation_id": "corr_987654",
  "recipient_phone": "+18095551234",
  "sender_id": "MyBrand",
  "provider": "primary_sms_provider",
  "accepted_at": "2026-04-13T12:30:00Z"
}
```

---

# 25. Example Status Transitions

- `received` -> `queued`
- `queued` -> `submitted`
- `submitted` -> `provider_accepted`
- `provider_accepted` -> `delivered`
- `submitted` -> `retry_pending`
- `retry_pending` -> `submitted`
- `retry_pending` -> `dead_lettered`
- `submitted` -> `failed`

---

# 26. Service Naming Recommendation

Suggested service names:

- `sms-api`
- `sms-intake`
- `sms-dispatcher`
- `sms-callback`
- `sms-retry-worker`
- `sms-monitor`

Suggested Kafka topics:

- `sms.accepted`
- `sms.retry`
- `sms.status-updates`
- `sms.dead-letter`

---

# 27. Final Operational Rules

- Never acknowledge acceptance before durable persistence
- Never publish to Kafka before DB state is secured
- Never retry permanent failures
- Never commit Kafka offsets before durable processing completes
- Always log and trace with correlation identifiers
- Always preserve status history
- Always monitor lag, delivery rate, and retry growth
- Always test replay and recovery paths

---

# 28. Recommended Next Deliverables

After SOP approval, the team should produce:

1. database schema DDL
2. Kafka topic and partition plan
3. service-by-service technical design
4. retry matrix by provider error code
5. dead-letter replay procedure
6. load testing plan
7. deployment and rollback checklist
8. API contract and callback contract
9. outbox implementation decision record

---

# 29. Approval Statement

This SOP defines the standard production procedure for a senior-level, high-volume SMS delivery platform built with **Go microservices**, **Kafka**, and **PostgreSQL**, emphasizing reliability, observability, horizontal scalability, and operational discipline.
