# 6. Map from Each Brief Item to Its Answer

Every item from [brief.md](brief.md) is quoted verbatim in the first column, next to where it is answered. `npm run check` fails if any brief item is missing from this map.

## 6.1 Design questions and the mandatory scenario

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| Design an event adapter that consumes contact events, validates and transforms them, calls the provider API, and records a reliable delivery result without blocking unrelated customers. | [01](01-component-diagram.md), [02](02-normal-flow-sequence.md), [05 Ordering](05-system-design-explanation.md#ordering) | A per-tenant consumer group with per-customer lanes, an Aurora ledger, and results published through a transactional outbox. Parking isolates a failing customer. |
| Draw the consume, transform, throttle, deliver and result-publication flow. | [01](01-component-diagram.md), [02](02-normal-flow-sequence.md) | Consume → dedup → parked check → validate/transform → token → fenced `IN_FLIGHT` → POST → ledger + outbox → commit → publish. |
| Define the input event envelope and the delivery-result event. Include identifiers and versioning. | [04 §4.1–4.6](04-event-contracts-and-json.md#41-input-event-envelope-comcrmcontactrequested-v1) | A CloudEvents 1.0 envelope (eventId, customerId, tenantid, correlationid, customersequence). Result `resultId = UUIDv5(eventId:transitionSeq)`. Major version in type and topic; minor version in BACKWARD-compatible schemas. |
| Explain partitioning and concurrency so events remain ordered per customer while throughput scales horizontally. | [05 Ordering, Scaling](05-system-design-explanation.md#ordering), [02 rebalance](02-normal-flow-sequence.md) | Key = customerId, 48 partitions, per-customer lanes, low-watermark commits, a cooperative hand-off with epoch fencing and `IN_FLIGHT` reconcile, 4–12 pods. |
| Design deduplication, retry with back-off, rate limiting and dead-letter handling. | [05 Recovery](05-system-design-explanation.md#recovery), [04 §4.5](04-event-contracts-and-json.md#45-status-and-error-semantics) | Ledger dedup plus `Idempotency-Key`. Jittered exponential back-off (1–60 s, 8 attempts or 10 min, frozen while the circuit is open). A 90 rps Redis bucket with AIMD on 429. A DLQ audit copy via the outbox. |
| Explain what happens when one customer has a poison message. Other customers must continue. | [03](03-poison-message-sequence.md), [05 Recovery](05-system-design-explanation.md#recovery) | The customer is parked: the blocking event and later events are held in Aurora and count as done, so the partition and everyone else keep flowing. |
| Define replay controls and the observability needed to distinguish backlog, provider throttling and invalid events. | [05 Recovery (Replay), Observability](05-system-design-explanation.md#observability), [04 §4.9](04-event-contracts-and-json.md#49-operator-api-excerpt) | Parked RETRY, REPLACE and SKIP plus results-only and redeliver replays, with approvals and audit. A three-column signal matrix and alerts. |
| For customer C123, event E2 repeatedly fails validation after E1 succeeds, while E3 and 20,000 events for other customers are waiting. | [03](03-poison-message-sequence.md), [04 §4.4](04-event-contracts-and-json.md#44-sample-delivery-results) | E1 is DELIVERED. E2 is REJECTED and C123 is parked (redeliveries are dedup hits). E3 is PARKED behind E2. The 20,000 flow at 90 rps. The operator fixes E2, then the owner drains E2 and E3 in order. |

## 6.2 Required submission items

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| One component diagram | [01](01-component-diagram.md) | Exactly one Mermaid flowchart with a legend and trust boundaries. |
| One normal-flow sequence and one poison-message sequence | [02](02-normal-flow-sequence.md), [03](03-poison-message-sequence.md) | One sequence each; 02 includes the 429 and rebalance variations. |
| Sample input and output event JSON | [04 §4.2, §4.4](04-event-contracts-and-json.md#42-sample-input-events) | E1–E4 inputs; results for DELIVERED, REJECTED, PARKED, SUPPRESSED_NO_CONSENT, and E2 after RETRY. |
| A maximum two-page explanation of ordering, scaling and recovery | [05](05-system-design-explanation.md), [PDF](05-system-design-explanation.pdf) | Renders to 2 A4 pages, enforced by `npm run check`. |

## 6.3 Given constraints

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| Input: Pub/Sub, Kafka or equivalent; at-least-once delivery | [05 Recovery](05-system-design-explanation.md#recovery) | Amazon MSK. Redelivery is handled by ledger dedup and the outbox. |
| Partitioning requirement: Ordering is required per customer, not globally | [05 Ordering](05-system-design-explanation.md#ordering) | Key = customerId; per-customer lanes; no global ordering. |
| Traffic: 1,000 events/second peak; bursts up to 3,000/second for 2 minutes | [05 Scaling](05-system-design-explanation.md#scaling) | The aggregate ceiling is 900 rps (10 tenants × 90), below the 1,000/s peak. The peak excess and the burst become bounded Kafka lag, drained at `backlog / (90 − tenant inflow)`. |
| Provider API: 100 requests/second per tenant; HTTP 429 and 5xx possible | [05 Scaling, Recovery](05-system-design-explanation.md#scaling) | 90 rps per-tenant token bucket, AIMD on 429, back-off and circuit breaker on 5xx. |
| Availability: Provider may be unavailable for up to 30 minutes | [05 Scaling, Recovery](05-system-design-explanation.md#recovery) | The circuit opens and partitions pause, so about 1.8M events wait in Kafka. Nothing is parked or dead-lettered. |
| Payload: Event ID, customer ID, template ID, parameters, channel and consent status | [04 §4.1](04-event-contracts-and-json.md#41-input-event-envelope-comcrmcontactrequested-v1) | All six fields are in `data`, with types and rules. Consent other than GRANTED gives SUPPRESSED_NO_CONSENT. |

## 6.4 Scope boundaries, evaluation criteria and technology choice

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| Do not redesign the AI application, source system or third-party platform. | [01](01-component-diagram.md), [05 Assumptions](05-system-design-explanation.md#assumptions) | The CRM and provider are out-of-scope boundaries. Their required behaviour is stated as assumptions A1, A3 and A4. |
| Do not create a full enterprise target architecture. Focus on the stated integration service and its immediate dependencies. | [01](01-component-diagram.md) | Only the adapter plus MSK, Aurora, Redis, the Schema Registry, Secrets Manager/KMS and OTel. |
| Do not write deployable code. Contract excerpts, pseudocode and data models are sufficient. | [04 §4.10](04-event-contracts-and-json.md#410-data-models-aurora-postgresql-pseudo-ddl) | Pseudo-DDL, transaction pseudocode and API excerpts only. `tools/` only checks the documents. |
| State any assumption that materially changes correctness or capacity. | [05 Assumptions](05-system-design-explanation.md#assumptions) | A1–A8, including source order, tenant count and sustained rate, provider idempotency, and retention. |
| Boundary clarity: the candidate solves the stated problem without redesigning unrelated systems. | [01](01-component-diagram.md) | Out-of-scope subgraphs; a tenant router is described but not built. |
| Contract quality: identifiers, API/event fields, status and error semantics are concrete. | [04](04-event-contracts-and-json.md) | Field tables, a binding status and terminal table, 13 error and reason codes, and operator API errors. |
| Distributed-systems correctness: retries, idempotency, ordering, concurrency and recovery are handled explicitly. | [05](05-system-design-explanation.md), [02](02-normal-flow-sequence.md), [03](03-poison-message-sequence.md) | Epoch fencing, `IN_FLIGHT` reconcile, outbox, frozen retry budget, dedup, with the residual limits stated. |
| Security: service identity, authorisation, validation, sensitive data and audit are addressed. | [05 Security](05-system-design-explanation.md#security), [01 trust boundaries](01-component-diagram.md#legend) | IRSA and IAM ACLs, OAuth2, schema validation, PII redaction with KMS, four-eyes approval, append-only audit. |
| Operability: correlation, metrics, logs, alerts and a diagnosable failure path are present. | [05 Observability](05-system-design-explanation.md#observability) | traceparent and correlationId, a signal matrix, alerts, and the parked inspection API. |
| Back-pressure design: the solution respects the provider limit without turning the broker or database into an uncontrolled queue. | [05 Scaling](05-system-design-explanation.md#scaling) | Pause partitions so the backlog stays in Kafka (bounded, alerted). Aurora holds only stuck customers, with soft and hard caps. |
| You may use GCP, Azure, AWS or technology-neutral components. Name the products you choose and explain only the decisions that materially affect the design. | [01](01-component-diagram.md), [05](05-system-design-explanation.md) | AWS: MSK, EKS, Aurora PostgreSQL, ElastiCache Redis, Glue Schema Registry, Secrets Manager/KMS, CloudWatch/X-Ray. |
