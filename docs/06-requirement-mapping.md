# 6. Requirement Mapping and Final Checklist

Every item from [brief.md](brief.md) is quoted verbatim in the first column of §6.1–6.4, next to where it is answered. `npm run check` fails if any brief item is missing from this map.

**Status key:** *Done (design)* means the item is answered in the documents. This is a design submission: nothing has been implemented, deployed or load-tested. *Checked* means `npm run check` also verifies it mechanically (required content, JSON parsing, valid statuses, Mermaid rendering, brief coverage, the 2-page limit).

## 6.1 Design questions and the mandatory scenario

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| Design an event adapter that consumes contact events, validates and transforms them, calls the provider API, and records a reliable delivery result without blocking unrelated customers. | [01](01-component-diagram.md), [02](02-normal-flow-sequence.md), [05 Ordering](05-system-design-explanation.md#ordering) | A per-tenant consumer group with per-customer lanes, an Aurora ledger, and results published through a transactional outbox. Parking isolates a failing customer. |
| Draw the consume, transform, throttle, deliver and result-publication flow. | [01](01-component-diagram.md), [02](02-normal-flow-sequence.md) | Main path 1–13 in the component diagram: consume → lane → validate → dedup → transform → circuit → token → POST → one Aurora transaction (ledger + outbox) → outbox publisher → results topic. |
| Define the input event envelope and the delivery-result event. Include identifiers and versioning. | [04 §4.1–4.6](04-event-contracts-and-json.md#41-input-event-envelope-comcrmcontactrequested-v1) | CloudEvents 1.0. The CloudEvents `id` is the canonical event identifier (no `data.eventId`). A result's `id` is `UUIDv5(eventId:transitionSeq)`, deterministic across re-publishes. Major version in `type` and topic; minor version in BACKWARD-compatible schemas. |
| Explain partitioning and concurrency so events remain ordered per customer while throughput scales horizontally. | [05 Ordering, Scaling](05-system-design-explanation.md#ordering), [02 rebalance](02-normal-flow-sequence.md) | Key = customerId, 48 partitions, per-customer lanes, low-watermark commits, 4–12 pods. Rebalance: cooperative hand-off, epoch fencing, `IN_FLIGHT` reconciled to a final outcome. Provider-side order is **conditional** on P1–P3 (see §6.5). |
| Design deduplication, retry with back-off, rate limiting and dead-letter handling. | [05 Recovery](05-system-design-explanation.md#recovery), [04 §4.5, §4.8](04-event-contracts-and-json.md#45-status-and-error-semantics) | Ledger dedup on the CloudEvents `id` plus the provider `Idempotency-Key`. Full-jitter back-off (1–60 s, 8 attempts or 10 min, frozen while the circuit is open). A 90 rps Redis bucket per tenant with AIMD on 429. 409 classified by provider code. A DLQ audit copy via the outbox. |
| Explain what happens when one customer has a poison message. Other customers must continue. | [03](03-poison-message-sequence.md), [05 Recovery](05-system-design-explanation.md#recovery) | The customer is parked: the blocking event and later events are held in Aurora and count as done, so the partition and every other customer keep flowing. |
| Define replay controls and the observability needed to distinguish backlog, provider throttling and invalid events. | [05 Recovery, Observability](05-system-design-explanation.md#observability), [04 §4.9](04-event-contracts-and-json.md#49-operator-api-excerpt) | RETRY, REPLACE, SKIP and REDELIVER (plus results-only), tenant-scoped, single and bulk, with approvals and audit. A three-column signal matrix and alerts. |
| For customer C123, event E2 repeatedly fails validation after E1 succeeds, while E3 and 20,000 events for other customers are waiting. | [03](03-poison-message-sequence.md), [04 §4.4](04-event-contracts-and-json.md#44-sample-delivery-results) | E1 `DELIVERED`. E2 `REJECTED` (`TEMPLATE_PARAM_MISSING`), C123 parked; redeliveries of E2 are dedup hits. E3 `PARKED` (`HELD_BEHIND_BLOCKER`). The 20,000 others flow at up to 90 rps per tenant (about 220 s on one tenant, about 22 s across 10). After the operator's decision the owner drains E2 then E3 and unparks C123. |

## 6.2 Required submission items

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| One component diagram | [01](01-component-diagram.md), [SVG](assets/01-component-diagram.svg) | One hand-laid-out SVG with a numbered main path, a legend and out-of-scope boundaries; trust boundaries listed under it. |
| One normal-flow sequence and one poison-message sequence | [02](02-normal-flow-sequence.md), [03](03-poison-message-sequence.md) | One Mermaid sequence each; 02 includes the 429 and rebalance variations, 03 the RETRY, REPLACE and SKIP branches. |
| Sample input and output event JSON | [04 §4.2, §4.4](04-event-contracts-and-json.md#42-sample-input-events) | Inputs E1–E5; results for DELIVERED, REJECTED, PARKED, SUPPRESSED_NO_CONSENT, another customer's DELIVERED, and E2 after RETRY. |
| A maximum two-page explanation of ordering, scaling and recovery | [05](05-system-design-explanation.md), [PDF](05-system-design-explanation.pdf) | Verified at 2 A4 pages, including A1–A8, both in the standalone PDF and as laid out inside [Final-Submission.pdf](../submission/Final-Submission.pdf); `npm run check` fails if either exceeds 2. |

## 6.3 Given constraints

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| Input: Pub/Sub, Kafka or equivalent; at-least-once delivery | [05 Recovery](05-system-design-explanation.md#recovery) | Amazon MSK. Redelivery is handled by ledger dedup and the outbox. |
| Partitioning requirement: Ordering is required per customer, not globally | [05 Ordering](05-system-design-explanation.md#ordering) | Key = customerId; per-customer lanes; no global ordering. |
| Traffic: 1,000 events/second peak; bursts up to 3,000/second for 2 minutes | [05 Scaling](05-system-design-explanation.md#scaling) | The aggregate ceiling is 900 rps (10 tenants × 90). 1,000/s is treated as a temporary peak; the excess and the burst become bounded Kafka lag, drained at `backlog / (90 − tenant inflow)`. Sustained demand must stay below 900/s overall and 90/s per tenant (A2). |
| Provider API: 100 requests/second per tenant; HTTP 429 and 5xx possible | [05 Scaling, Recovery](05-system-design-explanation.md#scaling) | 90 rps per-tenant token bucket, AIMD on 429, back-off and circuit breaker on 5xx. |
| Availability: Provider may be unavailable for up to 30 minutes | [05 Scaling, Recovery](05-system-design-explanation.md#recovery) | The circuit opens and partitions pause, so up to about 1.8M events wait in Kafka, or about 2.04M with an overlapping burst. Nothing is parked or dead-lettered. Drain: `backlog / (900 − aggregate inflow)`. |
| Payload: Event ID, customer ID, template ID, parameters, channel and consent status | [04 §4.1](04-event-contracts-and-json.md#41-input-event-envelope-comcrmcontactrequested-v1) | Event ID is the CloudEvents `id`; the other five are in `data`, with types and rules. Consent other than GRANTED gives SUPPRESSED_NO_CONSENT. |

## 6.4 Scope boundaries, evaluation criteria and technology choice

| Brief item (verbatim) | Where answered | One-line answer |
|---|---|---|
| Do not redesign the AI application, source system or third-party platform. | [01](01-component-diagram.md), [05 Assumptions](05-system-design-explanation.md#assumptions) | The CRM and provider are out-of-scope boundaries. What we need from them is stated as assumptions A1, A3 and A4. |
| Do not create a full enterprise target architecture. Focus on the stated integration service and its immediate dependencies. | [01](01-component-diagram.md) | Only the adapter plus MSK, Aurora, Redis, the Schema Registry, Secrets Manager/KMS and OTel. |
| Do not write deployable code. Contract excerpts, pseudocode and data models are sufficient. | [04 §4.10](04-event-contracts-and-json.md#410-data-models-aurora-postgresql-pseudo-ddl) | Pseudo-DDL, transaction pseudocode and API excerpts only. `tools/` only checks and renders the documents. |
| State any assumption that materially changes correctness or capacity. | [05 Assumptions](05-system-design-explanation.md#assumptions) | A1–A8: source order, tenant count and sustained rate, provider P1–P3, recipient resolution, retention, DELIVERED meaning, order definition, template version. |
| Boundary clarity: the candidate solves the stated problem without redesigning unrelated systems. | [01](01-component-diagram.md) | Dashed out-of-scope boxes; a tenant router is described as the evolution path but not built. |
| Contract quality: identifiers, API/event fields, status and error semantics are concrete. | [04](04-event-contracts-and-json.md) | Field tables, canonical ids, a binding status and terminal table, 16 error and reason codes, the provider response classification and operator API errors. |
| Distributed-systems correctness: retries, idempotency, ordering, concurrency and recovery are handled explicitly. | [05](05-system-design-explanation.md), [02](02-normal-flow-sequence.md), [03](03-poison-message-sequence.md) | Epoch fencing, `IN_FLIGHT` reconcile, outbox, frozen retry budget, dedup, 409 classification, with the residual limits stated. |
| Security: service identity, authorisation, validation, sensitive data and audit are addressed. | [05 Security](05-system-design-explanation.md#security), [01](01-component-diagram.md) (trust boundaries) | IRSA and IAM ACLs, OAuth2, schema validation, PII redaction with KMS, tenant-scoped RBAC, four-eyes approval, append-only audit. |
| Operability: correlation, metrics, logs, alerts and a diagnosable failure path are present. | [05 Observability](05-system-design-explanation.md#observability) | traceparent and correlationId, a signal matrix, alerts (including outbox age), and the parked inspection API. |
| Back-pressure design: the solution respects the provider limit without turning the broker or database into an uncontrolled queue. | [05 Scaling](05-system-design-explanation.md#scaling), [04 §4.10](04-event-contracts-and-json.md#410-data-models-aurora-postgresql-pseudo-ddl) | Paused partitions keep the backlog in Kafka (bounded, alerted). Aurora holds only stuck customers (soft and hard caps) and an outbox capped at 250,000 unpublished rows per tenant. |
| You may use GCP, Azure, AWS or technology-neutral components. Name the products you choose and explain only the decisions that materially affect the design. | [01](01-component-diagram.md), [05](05-system-design-explanation.md) | AWS: MSK, EKS, Aurora PostgreSQL, ElastiCache Redis, Glue Schema Registry, Secrets Manager/KMS, CloudWatch/X-Ray. |

## 6.5 Review issues resolved in this revision

| Issue | Resolution | Where |
|---|---|---|
| Provider ordering during rebalance | No unconditional claim. Order at the provider holds if it meets **P1** (keys kept ≥ 24 h), **P2** (no parallel processing of one key) and **P3** (2xx order = dispatch order); with **P4** we send `dispatchSeq`. Without P2, the residual risk is one duplicate or reorder per affected customer per unclean rebalance. | [05 Ordering](05-system-design-explanation.md#ordering), [02](02-normal-flow-sequence.md), spec A3 |
| Throughput assumptions | 1,000/s is a temporary peak; ceiling 900 rps; sustained demand < 900/s overall and < 90/s per tenant. The 20,000-event estimate states its tenant distribution. | [05 Scaling](05-system-design-explanation.md#scaling), [03](03-poison-message-sequence.md) |
| Outbox capacity | 250,000 unpublished rows per tenant; warn when the oldest row is > 60 s; page at > 300 s or 50% of the cap; back-pressure at 80% (resume < 60%); published rows deleted within 15 min; unpublished rows never discarded. | [04 §4.10](04-event-contracts-and-json.md#410-data-models-aurora-postgresql-pseudo-ddl), [05](05-system-design-explanation.md#scaling) |
| HTTP 409 classification | `IDEMPOTENCY_IN_PROGRESS`: re-poll, not an attempt. `IDEMPOTENCY_KEY_REUSED`: `IDEMPOTENCY_CONFLICT`, page. Business conflict or unrecognised 409: `PROVIDER_REJECTED_4XX`, park. | [04 §4.8](04-event-contracts-and-json.md#48-provider-request-excerpt), [05 Recovery](05-system-design-explanation.md#recovery) |
| Identity and terminal semantics | The CloudEvents `id` is canonical; result ids are `UUIDv5(eventId:transitionSeq)`; DELIVERED, SUPPRESSED_NO_CONSENT and SKIPPED are terminal, REJECTED and PARKED are not. `npm run check` rejects JSON samples that break these rules. | [04 §4.3–4.5](04-event-contracts-and-json.md#45-status-and-error-semantics) |
| Replay semantics | RETRY, REPLACE, SKIP and REDELIVER each have a defined key, duplicate risk and ordering rule; all go through the owner's ordered drain. REDELIVER is an approved, audited duplicate, never a silent one. | [04 §4.9](04-event-contracts-and-json.md#49-operator-api-excerpt), [05 Recovery](05-system-design-explanation.md#recovery) |

## 6.6 Final checklist

| Requirement | File | Status |
|---|---|---|
| Q1 Flow diagram (consume, transform, throttle, deliver, publish) | [01](01-component-diagram.md), [02](02-normal-flow-sequence.md) | Done (design), checked |
| Q2 Input envelope and result event, identifiers, versioning | [04](04-event-contracts-and-json.md) | Done (design), checked (JSON parses, statuses and ids valid) |
| Q3 Partitioning and concurrency | [05](05-system-design-explanation.md), [02](02-normal-flow-sequence.md) | Done (design) |
| Q4 Dedup, retry with back-off, rate limiting, DLQ | [05](05-system-design-explanation.md), [04](04-event-contracts-and-json.md) | Done (design) |
| Q5 Poison message isolation | [03](03-poison-message-sequence.md), [05](05-system-design-explanation.md) | Done (design), checked |
| Q6 Replay controls and observability | [04 §4.9](04-event-contracts-and-json.md#49-operator-api-excerpt), [05](05-system-design-explanation.md#observability) | Done (design) |
| Mandatory C123 scenario (E1, E2, E3, 20,000 others) | [03](03-poison-message-sequence.md), [04 §4.4](04-event-contracts-and-json.md#44-sample-delivery-results) | Done (design), checked |
| Deliverable: one component diagram | [01](01-component-diagram.md) | Done, checked (every component named in the SVG) |
| Deliverable: normal-flow sequence | [02](02-normal-flow-sequence.md) | Done, checked (Mermaid renders) |
| Deliverable: poison-message sequence | [03](03-poison-message-sequence.md) | Done, checked (Mermaid renders) |
| Deliverable: sample input and output JSON | [04](04-event-contracts-and-json.md) | Done, checked |
| Deliverable: explanation, at most two pages | [05 PDF](05-system-design-explanation.pdf) | Done, checked: 2 A4 pages standalone and 2 inside Final-Submission.pdf (verified by `npm run check`) |
| One-page summary | [README](../README.md#summary), page 2 of Final-Submission.pdf | Done, checked (1 A4 page) |
| Combined submission document | [submission/Final-Submission.pdf](../submission/Final-Submission.pdf) | Done, built by `npm run check` |
| Six given constraints | §6.3 | Done (design) |
| Scope boundaries and stated assumptions | §6.4, [05 Assumptions](05-system-design-explanation.md#assumptions) | Done (design) |
| Six evaluation criteria | §6.4 | Done (design) |
| Six review issues | §6.5 | Done (design), partly checked |
| Repository rule: no direct pushes to main | `.githooks/pre-push`, [README](../README.md) | Done (hook in place; all work on branch `docs/design-spec`) |
| Repository rule: semantic commits | git history | Done (Conventional Commits) |

## 6.7 Open assumptions and limits

These are stated, not resolved, because they depend on systems outside scope:
- **Provider P1–P3** (A3). If the provider can't guarantee them, provider-side order across an unclean rebalance is best effort, with the residual risk in §6.5.
- **Sustained rate** (A2). Above 90/s per tenant sustained, lag grows without bound; the fix is a higher provider quota, not an adapter change.
- **Tenant count** (A2). Above 10 tenants, the per-tenant consumer group model moves to the tenant router.
- **Source order** (A1). The adapter preserves Kafka order per customer; it can't repair order the CRM didn't publish.
- **Capacity figures** are calculations from the brief and these assumptions, not load-test results.
