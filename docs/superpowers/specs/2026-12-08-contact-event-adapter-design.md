# Contact Event Adapter: Design Spec

Date: 2026-12-08
Status: Draft for approval
Source brief: "System Design Question 2 | Candidate Submission" (CRM contact events → external messaging provider)

## 1. Intent

Produce a candidate submission for System Design Question 2. The submission designs **one integration service**, the Contact Event Adapter. It consumes CRM customer-contact events from Kafka, validates and transforms them, calls the external messaging provider within its rate limit, and records and publishes a reliable delivery result. Events must stay in order **per customer**, and one customer's failures must never block unrelated customers.

The reviewers grade six things, and every one must be visibly answered: boundary clarity, contract quality, distributed-systems correctness, security, operability, and back-pressure. The brief must be followed literally. No requirement, deliverable or evaluation point may be missing.

## 2. Goals, non-goals, anti-goals

**Goals**
- Answer all six design questions (§10 maps each one to a section) and resolve the mandatory C123 failure scenario explicitly.
- Produce every required deliverable: one component diagram, one normal-flow sequence, one poison-message sequence, sample input and output event JSON, and an explanation of at most two pages covering ordering, scaling and recovery.
- State every assumption that materially changes correctness or capacity.
- Keep the repo history clean: Conventional Commits, no direct commits or pushes to `main`, all changes through PRs.

**Non-goals (scope boundaries from the brief)**
- Redesigning the CRM, the AI application, or the provider platform.
- A full enterprise target architecture. Only the adapter and its immediate dependencies are in scope.
- Deployable code. Contract excerpts, pseudocode and data models only.

**Anti-goals (these fail even if everything else works)**
- Any path that lets a later event for a customer reach the provider before an earlier, still-undelivered event for that customer. Generic retry topics are an example.
- Any path where one customer's poison event stalls the partition and therefore other customers.
- Turning the database or the broker into an uncontrolled queue, for example by parking a whole provider outage into the DB.
- An explanation that runs over two pages.

## 3. Constraints (from the brief)

| Constraint | Value |
|---|---|
| Input | Kafka (chosen), at-least-once delivery |
| Ordering | Per customer, not global |
| Traffic | 1,000 events/s peak; bursts of 3,000/s for 2 min |
| Provider API | 100 requests/s per tenant; HTTP 429 and 5xx possible |
| Availability | Provider may be unavailable for up to 30 min |
| Payload | Event ID, customer ID, template ID, parameters, channel, consent status |

## 4. Approaches considered

1. **Retry topics (`retry-1m` → `retry-10m` → DLQ).** Rejected. A failed E2 moves to a retry topic while E3 is delivered, which breaks per-customer order.
2. **Stop the partition on failure.** Rejected. It keeps order, but C123's poison event would block every customer hashed to the same partition (about 1/48 of all customers).
3. **Per-customer lanes within each partition, plus a parked-customer store (chosen).** Each partition is fanned out into ordered lanes keyed by `customerId`. A customer that can't progress is *parked*: its blocking event and every later event for it go to a small, bounded parked store, and the Kafka offset advances. Provider-wide trouble (429, outage) is handled by a shared rate limiter and circuit breaker that **pause consumption**, so the backlog stays in Kafka rather than the DB.

**Ordering policy (decided):** strict per-customer order. When E2 fails validation, **E3 is held behind E2**. The customer stays parked until an operator RETRIES, REPLACES or SKIPS E2 (§9). The brief says the provider must receive events in order for each customer, and only *unrelated* customers must continue.

## 5. Technology choices (my calls; only decisions that affect the design)

AWS, chosen as the cloud:
- **Amazon MSK (Kafka).** Gives per-key ordering through partitions, retention long enough to hold the outage backlog, and pause/resume for back-pressure. Uses IAM auth and topic ACLs.
- **Adapter on Amazon EKS.** A stateless consumer-group deployment with horizontal scaling. Service identity comes through IRSA (IAM roles for service accounts).
- **Aurora PostgreSQL.** Holds the delivery ledger (dedup), the parked-customer store, the partition leases, the **transactional outbox**, and the operator audit log. It is the source of truth for event status. Every publication to Kafka (results and DLQ) is written to the outbox in the same transaction as the state change that causes it.
- **ElastiCache Redis.** A distributed token bucket for each provider tenant (atomic Lua script).
- **AWS Glue Schema Registry.** Versioned schemas for the input and result events, with BACKWARD compatibility.
- **Secrets Manager + KMS.** Provider OAuth client credentials and encryption at rest.
- **OpenTelemetry → CloudWatch/X-Ray.** Metrics, traces and logs.

## 6. Assumptions that materially change correctness or capacity

- **A1. The source preserves business order.** All four of these must hold; the adapter can't create order the source never had.
  - The CRM keys its topic by `customerId`.
  - It publishes each customer's events **in their intended business order**.
  - Its producer keeps that order across retries and concurrent sends (`enable.idempotence=true`, `max.in.flight.requests.per.connection ≤ 5`, `acks=all`).
  - It never publishes the same customer from two producers at once without coordination.

  Kafka only preserves *append* order. It can't tell whether the CRM appended E2 before E1 by mistake. A monotonically increasing `customersequence` per customer is **strongly preferred**, and the adapter uses it to detect gaps and regressions (§7.4). This is a precondition we state, not something we redesign.
- **A2. The provider tenant is in the event (`tenantId`), and each tenant gets its own adapter consumer group** (§7.2). Every group reads the whole input topic and handles only its tenant's events. A tenant that is throttled, in an outage, or over quota pauses only its own group, never other tenants' customers.

**Tenant count is assumed small and bounded: at most 10.**
- **Cost:** each group re-reads the full stream. At 10 tenants that is 10 × 1,000/s × about 1 KB, roughly 10 MB/s of extra MSK egress, plus 10 consumer groups to operate. That is acceptable at this scale.
- **Above 10 tenants, or if the re-read cost matters:** the evolution path is a stateless **tenant router**, `crm.contact-events.v1` → `contact.events.<tenantId>.v1`. Each tenant topic stays keyed by customerId, so per-customer order is preserved, because the router reads each source partition in order and produces with the same key and an idempotent producer. This adds one hop and one component, so it isn't built until the tenant count needs it. **Capacity consequence:** one tenant can never be served faster than 100 rps (90 rps working rate). The 1,000/s peak and the 3,000/s burst are therefore absorbed as Kafka lag and drained at `backlog / (90 − tenant inflow)`. For example, a 2-minute 3,000/s burst on one tenant brings in 360,000 events; 10,800 are delivered during the burst (90/s), so the accumulated backlog is about 349,200 events, which takes about 65 min to drain if the tenant's other traffic is near zero. The 1,000/s figure is a **temporary peak**. The aggregate ceiling is 10 tenants × 90 rps = **900 rps**, so the design holds only if **sustained aggregate demand stays below 900 events/s and each tenant's sustained inflow stays below 90/s**. If a tenant sustains more than that, no adapter design can keep up. It needs a higher provider quota, which is outside scope. We state this rather than hide it, and lag-time alerts (§10) catch it before Kafka retention (A5) is at risk. That keeps the broker a *bounded, monitored* buffer, not an uncontrolled queue.
- **A3. Provider contract required for the ordering and no-duplicate guarantees.** The adapter can't stop a request that is already executing inside the provider: a client timeout bounds only how long the adapter waits, not how long the provider keeps processing. Ordering at the provider can therefore only be proven if the provider has these properties.
  - **P1. Idempotency-key retention.** The provider keeps `Idempotency-Key` for at least 24 h. A repeated key returns the original outcome and is never processed a second time.
  - **P2. Concurrent-key safety.** A second request with a key whose first request is still executing is either held until the first finishes, or answered with a distinguishable "in progress" response (assumed to be `409` with code `IDEMPOTENCY_IN_PROGRESS`). It is never processed in parallel.
  - **P3. Acceptance defines order.** A 2xx means the message has been accepted into the provider's per-recipient processing order, and the provider dispatches each recipient's messages in acceptance order.
  - **P4 (optional, preferred). Ordering token.** The provider accepts a per-recipient monotonic `sequence` and rejects anything at or below the last accepted value.

  **What is guaranteed:**
  - **With P1–P3:** each customer's events are accepted in order and at most once, including across an unclean rebalance (§7.2, rule 3).
  - **With P4 as well:** the provider enforces order itself, which is the strongest form.
  - **If the provider has P1 but not P2:** a reconcile can race the original request inside the provider. Duplicate or out-of-order acceptance is then possible during an unclean rebalance; it is bounded to a single event per affected customer and must be accepted as a residual risk.
  - **Without P1:** delivery is at-least-once, and ordering holds except across an unclean rebalance.
  - No unconditional guarantee is claimed.
- **A4. The provider resolves the recipient address from `customerId`, or the address is in `parameters`.** The brief's payload has no address field, and we add none.
- **A5. Kafka retention of at least 7 days** on the input topic. That comfortably covers a 30-minute outage at the 1,000/s peak (about 1.8M events, roughly 2 GB at about 1 KB each), plus an overlapping 2-minute 3,000/s burst (+240k, about 2.04M events, about 2.1 GB), plus the drain window.
- **A6. A "delivered" result means the provider accepted the request** (2xx). Handset or inbox delivery receipts are out of scope.
- **A7. Order comes from Kafka offsets within a key** (given A1). When `customerSequence` is present, it verifies that order (§7.4).
- **A8. Template versions.** The adapter keeps a template catalog cache, refreshed every 5 minutes and on a miss, that resolves `templateId` to its active version, channel and placeholders. If the event carries the optional `templateversion` extension, validation uses exactly that version. Otherwise it uses the version active at validation time. The resolved version is recorded in the ledger and in the result, so a REPLACE or RETRY is auditable against the version actually used.

## 7. Design

### 7.1 Flow (consume → validate/transform → throttle → deliver → publish result)

1. **Consume.** The consumer group reads `crm.contact-events.v1` (48 partitions, keyed by customerId). Auto-commit is off.
2. **Dedup.** The adapter looks up `eventId` in the delivery ledger. If it is already terminal, nothing is re-sent, because its result is already durable in the outbox (step 8), and the event is marked done. If the stored payload hash differs, it raises `DUPLICATE_CONFLICT` (category INTEGRITY): no ledger change and no result, so the original's status stands; the customer is not parked; a DLQ copy is written, it pages, and the offset is done.
3. **Parked check.** If the customer is parked, then in one transaction the event is appended to the parked store (status `HELD`) and a `PARKED` result is written to the outbox. The event is then marked done.
4. **Validate.** Checks the schema (registry), required fields, the channel enum, the template (resolved per A8: it exists and is active for the channel), that the parameters match that version's placeholders, and size limits. A template miss triggers one catalog refresh before `TEMPLATE_UNKNOWN` is declared. Consent is checked last. A consent status other than `GRANTED` produces terminal `SUPPRESSED_NO_CONSENT`, with no provider call and no parking, because withheld consent is a valid business outcome and not a poison event.
5. **Transform.** Maps to the provider request, redacting nothing on the wire but redacting everything in logs.
6. **Throttle.** Takes a token from the tenant's bucket (Redis, 90 rps with burst 10, giving 10% headroom). Every HTTP attempt, retries included, costs a token. The circuit breaker is checked first.
7. **Deliver.** First comes a **fenced** ledger transition to `IN_FLIGHT` (conditional on the partition lease epoch, §7.2); a pod that has lost its lease can't dispatch. Then it POSTs to the provider with `Idempotency-Key: eventId`, a 5 s timeout, and `traceparent`.
8. **Record (transactional outbox).** One Aurora transaction, fenced by the epoch, updates the ledger (`IN_FLIGHT → DELIVERED`, `version + 1`) and inserts the result row into `outbox`, plus a DLQ row when applicable. The **outbox publisher** then publishes it to `contact.delivery-results.v1` or `contact.events.dlq.v1`, keyed by customerId, with an idempotent producer and `acks=all`, and marks the row published.
9. **Commit.** Commits the partition's offset at its **low watermark**: the highest offset with every earlier offset done. "Done" means the event's outcome is committed in Aurora (terminal, parked, or a dedup hit). It doesn't wait for the Kafka publish, because the outbox guarantees that.

**Outbox publisher.** The partition owner publishes its own partitions' outbox rows in `outbox_id` order, so the results for one customer come out in transition order. A crash before publishing leaves the row unpublished, and the next owner publishes it. A crash after publishing but before marking it published produces a duplicate, which consumers dedup by `resultId`. **Outbox capacity.** Kafka publication can fail on its own, independently of provider delivery, so the outbox needs an explicit bound.
- **Growth:** one row per processed event, and two per rejected event (result + DLQ copy). Validation failures, held results and consent suppressions need no provider call, so they are not limited to 90 rows/s: a mass validation failure at the 1,000/s peak produces about 2,000 rows/s (about 6,000 rows/s in a 3,000/s burst). About 2 KB per row.
- **Cap:** 250,000 **unpublished** rows per tenant, about 500 MB; across 10 tenants at most about 5 GB, sized into Aurora storage. Rows accumulate only while Kafka publication fails. The 80% back-pressure point (200,000 rows) is reached in about 37 min at 90 rows/s, about 100 s at 2,000 rows/s, or about 33 s at 6,000 rows/s, so the back-pressure, not the growth rate, bounds the outbox.
- **Maximum unpublished age:** the target is under 5 s. Warn at an oldest row over 60 s, and page at over 5 minutes or at 50% of the cap.
- **Back-pressure:** at 80% of the cap, the tenant's consumer group stops taking new events. It pauses partitions and stops dispatching, so no new rows are created. Lanes already in flight finish and record their outcome. The backlog stays in Kafka, and the group resumes below 60%.
- **Never discarded:** unpublished rows are never deleted or dropped. The ledger stays the system of record for every outcome, and `results-only` replay can re-emit any result.
- **Cleanup:** published rows are deleted in batches of at most 10,000, **within 15 minutes of publication**. The published set is therefore at most about 81,000 rows per tenant.

### 7.2 Partitioning and concurrency

- **48 partitions** are provisioned up front, because changing the partition count remaps keys and breaks order during the change. There are 4–12 adapter pods (HPA on lag), each owning several partitions.
- Inside a pod, each partition is split into **per-customer lanes**: at most one in-flight event per customer, with parallelism across customers. The idea is the same as Confluent Parallel Consumer's key-ordered mode.
- Throughput is set by the provider, not the consumers. Needed in-flight requests ≈ rate × latency (90 × 2 s p99 ≈ 180), so the per-pod in-flight cap is about 64.
- **Tenant isolation:** each provider tenant has its own consumer group (`contact-adapter.<tenantId>`), which reads every partition and marks other tenants' events done without processing them. Pausing for back-pressure is therefore per tenant. This is the only way to isolate tenants without changing the CRM's partition key, which is out of scope.
- **Bounded buffering:** each partition holds at most 5,000 uncommitted, buffered records. A partition has exactly one owner pod within a tenant group, so the limit is per partition per tenant group: worst case 48 × 5,000 = 240k records in memory across the group. When a partition is full, it is `pause()`d, and the backlog stays in Kafka. Inside a tenant group, a full partition only happens when the tenant as a whole can't send (rate limit or circuit), and then every customer of that tenant is waiting anyway.
- **Hot customer during retry:** each customer may have at most 100 buffered events behind an in-lane retry. A customer that exceeds this is **spilled to the parked store** (reason `RETRY_IN_PROGRESS`, auto-released once the retry succeeds), so it can't fill the partition buffer and stall its neighbours. Spilling only happens while the tenant's circuit is closed. While it is open, nothing spills (§7.3).
- **Rebalance protocol.** A DB lease alone can't stop an HTTP request that is already running, so ordering across a change of owner rests on four rules together.
  1. **Cooperative hand-off.** Partitions are assigned with the `CooperativeStickyAssignor`, so only moved partitions are revoked. In `onPartitionsRevoked`, the old owner (a) stops dispatching new requests for that partition, (b) waits for its in-flight requests to finish, bounded by the 5 s HTTP timeout plus 1 s, (c) commits their outcomes and the low watermark, and (d) releases its lease (`owner = NULL`). Only then does the revoke callback return and the new owner start.
  2. **Fencing epochs on every state change.** The `partition_lease(tenant_id, partition, epoch, owner, heartbeat_at)` table holds the lease. On assignment, the new owner increments the epoch and only then loads that partition's parked customers and in-flight events. Every state transition carries `… AND epoch = :myEpoch` and rolls back if the epoch has moved on. That covers `→ IN_FLIGHT` (dispatch is impossible without it), the outcome write, parking, draining and outbox inserts. A zombie old owner therefore can't park C123/E2, or start a new dispatch, after the new owner has loaded state.
  3. **Reconcile to a final outcome before advancing.** Some requests were in flight when the old owner died or timed out without a clean revoke; these are ledger rows that are still `IN_FLIGHT`. For each one, the new owner re-sends **the same event, with the same `Idempotency-Key` and the same `dispatchSeq`**. It does **not** dispatch that customer's next event until it holds a **final** outcome for that event: a 2xx, or a definitive 4xx.
     - A `409 IDEMPOTENCY_IN_PROGRESS` reply means Pod A's original E1 is still executing in the provider. The new owner waits and re-polls with the same key (back-off 1 s up to 10 s; this doesn't count as an attempt).
     - A timeout or 5xx is retried the same way.

     The race in which Pod A sends E1, loses ownership, and Pod B moves on to E2 while E1 is still executing is resolved by **P2**: Pod B can't get a final answer for E1 until the provider has finished E1. So E2 is only sent after E1 has been accepted (P3), and acceptance order stays E1 → E2.
     - `dispatchSeq` is a per-customer counter (`customer_state.next_dispatch_seq`) assigned in the fenced `→ IN_FLIGHT` transaction and stored on the ledger row. It is sent as `sequence` when the provider supports P4.
  4. **Self-fencing pods.** A pod that can't renew its lease heartbeat within 10 s (the Kafka `session.timeout.ms` is 15 s) stops all dispatching straight away. With the 5 s HTTP timeout, the longest zombie window (10 s + 5 s) is no longer than the 15 s session timeout. Any overlap that remains is covered by rule 3: the new owner reconciles `IN_FLIGHT` before advancing.
  - **The guarantee and its limits:** per-customer acceptance order and at-most-once acceptance hold if, and only if, the provider meets P1–P3 (A3). With P4 the provider enforces order itself. Rules 1, 2 and 4 make a reconcile rare: it only happens on a crash or a missed heartbeat, never on a clean rebalance or a deploy. Rule 3 makes it safe. Without P2, the residual risk is one possible duplicate or reorder per affected customer per unclean rebalance. This is stated, not hidden.

### 7.3 Failure classification and handling

| Class | Examples | Handling |
|---|---|---|
| Permanent, event-level | Schema invalid, unknown template, missing parameter, sequence regression, provider 400/404/422 | No retry. **Park the customer** with that event blocking. Write a non-terminal `REJECTED` result and a DLQ audit copy to the outbox in the same transaction. |
| Business outcome | Consent not GRANTED | Terminal `SUPPRESSED_NO_CONSENT`. Customer not parked. |
| Transient, event-level | Timeout, connection error, 5xx | Retry in the lane with exponential back-off and full jitter (1 s, 2 s, 4 s … capped at 60 s), up to 8 attempts or 10 minutes. Then park the customer with reason `RETRY_EXHAUSTED`. The parked scheduler retries it automatically every 5 minutes with the same `Idempotency-Key`, until **`firstAttemptAt + 24 h`** (P1 retention runs from the first send, not from parking). After that it becomes operator-only, because a resend after the key has expired could duplicate. |
| Provider 409, classified by the provider's error code (A3) | `IDEMPOTENCY_IN_PROGRESS`: same key, original still executing | **Not a failure.** Wait and re-poll with the same key (1 s up to 10 s back-off; not an attempt). If it is still in progress after 10 minutes, park with `RETRY_EXHAUSTED`: the outcome is unknown, so the same key is kept. |
| | `IDEMPOTENCY_KEY_REUSED`: same key, different payload | **Permanent, and an adapter defect.** `REJECTED / IDEMPOTENCY_CONFLICT`, park, page. It can't happen in normal operation, because changed payloads always use `eventId:releaseId` (§7.7). |
| | Any other 409: a genuine business conflict, such as recipient state | **Permanent.** `REJECTED / PROVIDER_REJECTED_4XX`, park for an operator. An **unrecognised** 409 is also treated as permanent, because retrying blindly could break ordering. |
| Provider throttling | 429 | Honour `Retry-After`. The tenant's bucket drops its rate multiplicatively (×0.5) and recovers additively. No attempt is consumed. |
| Provider outage | 5xx, timeouts, connection errors on more than 50% of at least 20 calls in 30 s | **Circuit OPEN** for the tenant. Lanes for that tenant wait, and once buffers fill the partitions pause. One half-open probe runs every 30 s. Nothing is parked or dead-lettered, and the outage backlog stays in Kafka. On close, the token bucket ramps delivery back up. |

**What counts as an attempt:** the 8-attempt limit counts only the event's own transient failures: timeouts, connection errors and 5xx. **HTTP 429 never counts**, because it is tenant-level throttling, not a fault of the event. Each 429 still costs a token. If 429s persist for more than 5 minutes, an alert fires (§10).

**Retry budget clock:** an event's attempt count and its 10-minute window only advance while the tenant's circuit is CLOSED and the failure is the event's own. Time spent waiting on an open circuit, on `Retry-After`, or on the token bucket is frozen and doesn't count. A 30-minute outage therefore never parks a customer or sends anything to the DLQ, and the outage backlog stays in Kafka.

### 7.4 Deduplication and idempotency

- **`delivery_ledger`** (PK `event_id`): `customer_id, tenant_id, payload_sha256, template_version, dispatch_seq, status, attempts, provider_message_id, last_error_code, partition, offset, version, created_at, updated_at`. Statuses: `RECEIVED → IN_FLIGHT → DELIVERED | SUPPRESSED_NO_CONSENT | REJECTED | PARKED | SKIPPED`. `REJECTED` and `PARKED` may later move on to `IN_FLIGHT` (on release) or to `SKIPPED`. Each change is a conditional, epoch-fenced `UPDATE … WHERE version = :v`, and `version` goes up by 1 on every transition. RECEIVED = 1, so a DELIVERED result has transitionSeq ≥ 3.
- **Transition sequence and result identity.** Each transition of an event writes one result, carrying `transitionSeq` equal to the new ledger `version`, with `resultId = UUIDv5(namespace, eventId + ":" + transitionSeq)`. The same event can produce several results (for example REJECTED, then later DELIVERED). Each has a distinct, deterministic ID, and a republished duplicate of the same transition has the same ID. Consumers keep the result with the **highest `transitionSeq` per `eventId`** as current.
- **A crash after the provider returns 2xx but before the ledger and outbox transaction** means the ledger is still at `IN_FLIGHT`. The new or restarted owner reconciles by re-sending with the same `Idempotency-Key` (§7.2, rule 3), and the provider returns the original outcome (A3).
- **A crash after that transaction commits:** the result is already in the outbox and will be published. Redelivery of the input event finds a ledger state that is terminal or parked, and does nothing. **No gap between Aurora and Kafka remains, for results or for the DLQ.**
- **`customer_state`** (`customer_id, last_accepted_seq, next_dispatch_seq`) is used when `customersequence` is present:
  - An event at or below `last_accepted_seq` with a **known** eventId is a duplicate and is dropped.
  - One with an **unknown** eventId is a source-order regression. It becomes `REJECTED / SEQUENCE_REGRESSION`, and the customer is parked for an operator.
  - A jump of more than 1 is logged and counted as `sequence_gap_total`. It is not blocking, because the CRM may legitimately filter events.
  - Replayed events keep their original sequence and skip the regression check (§7.7).

### 7.5 Parked store (poison isolation, bounded)

- **`parked_customer`**: `customer_id PK, tenant_id, partition, blocking_event_id, reason_code, parked_at, state (PARKED | RELEASE_REQUESTED | DRAINING), held_count`.
- **`parked_event`**: `event_id PK, customer_id, kafka_offset, payload (KMS-encrypted), status, held_at`. Ordered by `kafka_offset`.
- **Bounds:** these apply to the parked store, never to an outage backlog (§7.3), so the DB only ever holds events for customers that are individually stuck.
  - **Per customer, 10,000 held events (a soft cap).** Reaching it pages someone, with the customer ID. Holding continues: events are never dropped and the partition isn't paused, so one noisy poisoned customer can't block its neighbours.
  - **Per tenant, 500k rows (the hard cap).** A warning fires at 80%. At 100%, that tenant's group pauses, someone is paged, and only that tenant stops. This is the last-resort guard that stops the DB becoming an uncontrolled queue. It is sized to hold any single customer's realistic backlog for the 72-hour escalation window.
  - Nothing is ever auto-dropped. Losing an event silently is worse than pausing one tenant.
- **Only the partition owner drains a customer.** An operator action sets `RELEASE_REQUESTED`; the owner polls its partitions' `parked_customer` rows every 1 s. The owning pod's lane drains held events in offset order through the normal pipeline. Live events for that customer keep appending until the backlog is empty, then the row is deleted in the same transaction as the emptiness check. This prevents races between live and drained events.

### 7.6 Mandatory scenario: C123 / E1 ✓, E2 ✗ validation, E3 + 20,000 others waiting

1. E1 is validated, throttled and delivered. The ledger records `DELIVERED` and a result is published.
2. E2 fails validation (e.g. `TEMPLATE_PARAM_MISSING`). The failure is permanent, so there is no retry loop. In one DB transaction, fenced by the partition lease epoch (§7.2):
   - the ledger is set to `REJECTED`;
   - `parked_customer(C123, blocking=E2)` is inserted;
   - E2 is stored in `parked_event`;
   - two **outbox** rows are added: a `REJECTED` result (`terminal=false`, `parked=true`) and a DLQ audit copy with error headers.

   The offset becomes done, and the outbox publisher emits both rows.
3. E3 for C123 arrives. The lane sees C123 is parked. In one transaction it holds E3 in `parked_event` and writes a `PARKED` result (`terminal=false`, `blockedByEventId=E2`) to the outbox. It then marks the offset done. **E3 is never sent ahead of E2.**
4. The 20,000 events for other customers flow through their own lanes. The partition's low watermark keeps advancing, because the C123 events count as done once they are durably parked. Reading them from Kafka takes well under a second; their delivery is limited only by the provider rate. **Estimate assumptions:** if all 20,000 belong to C123's tenant, and that tenant has no other traffic, they take about 220 s at 90 rps. If they are spread evenly across 10 tenants, about 22 s. Either way, C123 has no effect on the time.
5. Alerts fire on `parked_customers > 0` and `oldest_parked_age > 15 min`. If C123 is still blocked after 4 hours, a `customer_blocked_duration` escalation fires. The operator inspects (redacted view) and chooses: **RETRY** (re-validate after a config or template fix), **REPLACE** (send a corrected E2′ in E2's position, audited, which needs a second approver), or **SKIP** (mark E2 terminal `SKIPPED`, audited, which also needs a second approver).
6. The release then drains E2 (or E2′) followed by E3 in order. Each transition writes a new result with a higher `transitionSeq`; for example, E2 goes REJECTED (seq 2), then DELIVERED (seq 4). C123 is unparked and new C123 events flow live again.

### 7.7 Replay controls

- **Parked actions** (RETRY, REPLACE, SKIP) go through the operator API (§7.8) and are audited.
- **DLQ re-drive.** The DLQ topic is an **audit and inspection copy only**. Nothing ever consumes it into the provider. The authoritative copy of a dead-lettered event is its `parked_event` row, and re-drive means an operator RETRY or REPLACE on that parked customer. Re-drive therefore always passes through the owner's ordered drain and can't bypass customer ordering. A DLQ record whose ledger state is already terminal is ignored by re-drive.
- **Interaction with existing state and sequences:**
  - A replay never creates a new eventId.
  - Each replayed transition increments the ledger `version`, so it produces a new `transitionSeq` and `resultId`.
  - Replayed events keep their original `customersequence` and are exempt from the regression check. `last_accepted_seq` only moves forward.
  - `results-only` replay doesn't change the ledger: it re-emits the current result as it stands, with the same `resultId`.
- **The four operations are distinct:**

| Operation | Applies to | Payload | Provider call / Idempotency-Key | Duplicate risk | Ordering |
|---|---|---|---|---|---|
| **RETRY** | the blocking event of a parked customer | unchanged | `eventId` if the outcome is unknown (`RETRY_EXHAUSTED`); `eventId:releaseId` if it was known-final (validation or 4xx) | none within `firstAttemptAt + 24 h` (deduped by P1) or when known-final (never accepted). After the window: `409 KEY_WINDOW_EXPIRED` unless `acknowledgeUnknownOutcome` with an approver, then key `eventId:releaseId` and a **possible duplicate**, audited | drained by the owner, first in the customer's held queue |
| **REPLACE** | the blocking event | a corrected payload (approver); the original is kept in `operator_audit` | `eventId:releaseId`; the eventId identity is kept | none: allowed only when the original is known-final; with an unknown outcome `409 OUTCOME_UNKNOWN` (RETRY first), or after the window an acknowledged, audited possible duplicate | takes the original's position |
| **SKIP** | the blocking event | n/a | **no call**; becomes `SKIPPED` (terminal) | none when known-final; with an unknown outcome `409 OUTCOME_UNKNOWN`, or after the window only with `acknowledgeUnknownOutcome` (audited) | the drain continues with the next held event |
| **REDELIVER** | an event that was already **completed** | unchanged | `eventId:replayId` (approver plus a dry run) | **an intentional, approved duplicate.** The provider sends the message again, which is the purpose; it is audited, never silent. | the customer is parked for the replay, and the selected events are re-sent in their original relative order with nothing interleaved. It can't, and doesn't claim to, restore historical order relative to later events that were already delivered. |

- **Time-range replay** runs a separate consumer group on the input topic from a timestamp or offset range, with a filter by customer, tenant or event IDs. It has two modes. `results-only` republishes stored results from the ledger without calling the provider. `redeliver` sends to the provider again, ignoring ledger dedup for the selected events, and needs a second approver plus a mandatory dry run that shows counts. A redelivery uses `Idempotency-Key = eventId + ":" + replayId`, because otherwise the provider would dedup it and silently do nothing. The replay job **never calls the provider and never parks**. It only writes `replay_request` rows. Each partition owner polls `replay_request` (and `parked_customer`) for its partitions every 1 s, then itself parks the customer (`REPLAY_IN_PROGRESS`), inserts the selected events into `parked_event` ahead of that customer's held events, and drains them under the lease epoch (§7.2). The ledger stays `DELIVERED`; each successful redelivery writes one more `DELIVERED` result carrying `data.replayId`, and a failed one writes no result (audit and replay report only). This keeps it so there is a single sender per customer and no interleaving with live traffic. Replay drains are capped at 20% of the tenant's tokens so live traffic is never starved.
- Every replay produces audit records: actor, reason, scope, counts and timestamps.

### 7.8 Operator API (contract excerpt)

Every path is **tenant-scoped**, and RBAC checks the token's `tenants` claim against `{tenantId}`:

```
GET  /v1/tenants/{tenantId}/parked?reason=&templateId=&olderThan=   (role: adapter-viewer)
GET  /v1/tenants/{tenantId}/parked/{customerId}                     (redacted payloads)
POST /v1/tenants/{tenantId}/parked/{customerId}/retry               (role: adapter-operator)
POST /v1/tenants/{tenantId}/parked/{customerId}/replace  {eventId, correctedPayload, reason}  (operator + approver)
POST /v1/tenants/{tenantId}/parked/{customerId}/skip     {eventId, reason}                    (operator + approver)
POST /v1/tenants/{tenantId}/parked:retry {reasonCode, templateId, parkedBefore, dryRun, reason}  (bulk; operator + approver)
POST /v1/tenants/{tenantId}/replays {mode, from, to, filter, dryRun, reason}                  (operator + approver)
```

**Release Idempotency-Key:** when the blocking event's prior outcome is known-final (it never reached the provider, or the provider returned a final 4xx), an operator RETRY or REPLACE sends `Idempotency-Key = eventId:releaseId`. Reusing `eventId` would return the cached 4xx. When the outcome is unknown (`RETRY_EXHAUSTED` after a timeout), the key stays `eventId`. SKIP never calls the provider.

Errors: `403 TENANT_NOT_AUTHORISED`, `404 CUSTOMER_NOT_PARKED`, `409 RELEASE_IN_PROGRESS`, `412 VERSION_MISMATCH`, `422 CORRECTED_PAYLOAD_INVALID`, `403 APPROVAL_REQUIRED`.

## 8. Contracts

### 8.1 Input envelope: CloudEvents 1.0, `type = com.crm.contact.requested`, major version 1

Required envelope fields: `specversion`, `id` (**the canonical eventId**, UUID; it is not repeated inside `data`), `source`, `type`, `subject` (customerId), `time`, `datacontenttype`, `dataschema` (registry URI with minor version). Extensions: `tenantid`, `correlationid`, `traceparent`, `customersequence` (optional but strongly preferred, A1), and `templateversion` (optional, A8). `data` fields: `customerId` (must equal `subject`, otherwise `SCHEMA_INVALID`), `templateId`, `parameters` (map of string to string), `channel` (`SMS | EMAIL | PUSH | WHATSAPP`), `consent { status: GRANTED | DENIED | WITHDRAWN | UNKNOWN, capturedAt }`.

**Versioning:**
- The major version is in `type` and in the topic name (`.v1`).
- Minor, additive changes go in `dataschema` under registry BACKWARD compatibility.
- The adapter supports majors N and N−1 at the same time during a migration.
- An unknown major is permanent invalid, so the event is parked.

### 8.2 Delivery-result event: `type = com.adapter.contact.delivery-result`, v1

Topic `contact.delivery-results.v1`, keyed by customerId. The CloudEvents `id` **is** the resultId: `UUIDv5(namespace, eventId + ":" + transitionSeq)`. It is not repeated inside `data`. One result is written per ledger transition into a reportable status (§7.4). `data` fields:
- `eventId` (the input event's CloudEvents `id`), `transitionSeq`, `customerId`, `tenantId`, `correlationId`
- `status`: `DELIVERED | SUPPRESSED_NO_CONSENT | REJECTED | PARKED | SKIPPED`
- `terminal`: boolean, fixed by status (table below)
- `parked`: boolean, and `park { blockingEventId, parkedAt, heldCount }` when parked
- `templateVersion`
- `reason { code, category: VALIDATION | CONSENT | PROVIDER_PERMANENT | RETRY_EXHAUSTED | SEQUENCE | ORDERING | OPERATOR, retryable, detail }`
- `blockedByEventId`
- `provider { messageId, httpStatus }`
- `attempts`, `firstAttemptAt`, `completedAt`
- `source { topic, partition, offset }`
- `adapterVersion`

**Status semantics (binding):**

| Status | Terminal? | Meaning | Can be followed by |
|---|---|---|---|
| `DELIVERED` | Yes | The provider accepted the request (2xx) | nothing, except a further `DELIVERED` carrying `data.replayId` from an approved REDELIVER |
| `SUPPRESSED_NO_CONSENT` | Yes | Consent was not GRANTED, so the provider wasn't called | nothing |
| `SKIPPED` | Yes | An operator skipped the event, with an approver | nothing |
| `REJECTED` | **No** | Failed permanently; the customer is parked and **awaiting correction** | `DELIVERED`, `SUPPRESSED_NO_CONSENT`, `SKIPPED` (after RETRY, REPLACE or SKIP), or `REJECTED` again |
| `PARKED` | **No** | Held behind a blocking event (`HELD_BEHIND_BLOCKER`), spilled (`RETRY_IN_PROGRESS`) or held for a replay (`REPLAY_IN_PROGRESS`) | `DELIVERED`, `SUPPRESSED_NO_CONSENT`, `REJECTED`, `SKIPPED` |

Every event eventually reaches exactly one terminal status. Consumers treat the highest `transitionSeq` per `eventId` as current.

**Error codes:** `SCHEMA_INVALID`, `UNSUPPORTED_VERSION`, `TEMPLATE_UNKNOWN`, `TEMPLATE_CHANNEL_MISMATCH`, `TEMPLATE_PARAM_MISSING`, `PAYLOAD_TOO_LARGE`, `CONSENT_NOT_GRANTED`, `PROVIDER_REJECTED_4XX`, `RETRY_EXHAUSTED`, `SEQUENCE_REGRESSION`, `DUPLICATE_CONFLICT` (category INTEGRITY, no result), `SKIPPED_BY_OPERATOR`, `HELD_BEHIND_BLOCKER` (reason for held PARKED events, category ORDERING), `IDEMPOTENCY_CONFLICT`, `RETRY_IN_PROGRESS` (spill), `REPLAY_IN_PROGRESS` (16 codes).

The final deliverable shows sample JSON for E1 (`DELIVERED`), E2 (`REJECTED`, parked) and E3 (`PARKED`, blocked by E2).

## 9. Security

- **Service identity.** IRSA roles per workload. MSK uses IAM auth with ACLs: the adapter may only READ the input topic and its consumer group, and WRITE the results and DLQ topics. Only the CRM principal can produce to the input topic.
- **Provider authorisation.** OAuth2 client credentials per tenant, held in Secrets Manager and rotated. TLS 1.2+ egress through a fixed NAT IP that the provider can allowlist.
- **Validation.** Schema validation against the registry, size caps, and enum and format checks. The `source` field is checked against an allowlist.
- **Sensitive data.** `parameters` may contain PII. Logs and traces carry IDs only, never parameter values. Aurora, MSK and Redis are encrypted with KMS. The DLQ and parked payloads are access-restricted. DLQ copies and ledger rows with a terminal status are kept 30 days; parked customers, their `parked_event` rows and those events' ledger rows are exempt from expiry until released, so a held event is never dropped by retention. Operator views are redacted by default.
- **Audit.** An append-only `operator_audit` table (no UPDATE or DELETE grants) records actor, action, before and after state, reason and approver. CloudTrail covers infrastructure access.

## 10. Observability: telling backlog, provider throttling and invalid events apart

- **Correlation.** `traceparent` and `correlationId` run from the CRM event through the provider call to the result. Every log line carries `eventId, customerId, tenantId, partition, offset, attempt, outcome, traceId`.
- **Backlog signals.**
  - `consumer_lag_records` and `consumer_lag_seconds` (now minus the time of the oldest uncommitted event), per partition.
  - `paused_partitions`.
  - `buffered_records`.
  - `token_bucket_utilisation`.
- **Provider-throttling signals.**
  - `provider_responses_total{status}`, especially 429.
  - `ratelimit_wait_seconds`.
  - `circuit_state{tenant}`.
  - `provider_latency_seconds`.
- **Invalid-event signals.**
  - `validation_failures_total{code}`.
  - `parked_customers`, `parked_events`, `oldest_parked_age_seconds`.
  - `customer_blocked_duration_seconds`, the maximum over parked customers. The customer ID goes in logs and the parked API, not as a metric label, to limit cardinality.
  - `dlq_events_total`.
  - `sequence_gap_total`.
- **Pipeline health.**
  - `outbox_unpublished_rows`, `outbox_oldest_unpublished_age_seconds`.
  - `lease_fencing_rejections_total`.
  - `inflight_reconciliations_total`.

**Diagnosis matrix**

| Symptom | Cause |
|---|---|
| Lag rising, bucket at 90 rps, no 429s, circuit closed | Demand above quota: normal **backlog** |
| Lag rising, 429s rising or circuit open | **Provider throttling or outage** |
| Lag flat, parked count or DLQ rate rising | **Invalid events** |

**Alerts**
- Warn when lag is over 5 minutes. Page when it is over 30 minutes.
- Page when the circuit has been open for more than 5 minutes.
- Warn when 429s exceed 1% of calls.
- Page when the oldest parked event is more than 15 minutes old.
- Warn when the parked store passes 80% of its cap.
- Warn on a DLQ spike.
- Page on `DUPLICATE_CONFLICT`.
- Warn when 429s have persisted for more than 5 minutes.
- **Long-blocked customer:** warn when a customer has been blocked for more than 1 hour (`customer_blocked_duration_seconds > 3600`), and escalate to the service owner after 4 hours.
- Outbox: warn when `outbox_oldest_unpublished_age_seconds` exceeds 60. Page when it exceeds 300, or when unpublished rows pass 50% of the cap. Back-pressure starts at 80%.
- Warn when `lease_fencing_rejections_total` is greater than 0 outside a deployment window.
- Warn on any `SEQUENCE_REGRESSION`.

## 10a. Review-driven decisions (2026-12-08)

Five issues came out of review, and each now has a decision:
1. **Rebalance ordering against in-flight HTTP:** a cooperative hand-off, epoch fencing on every transition, reconciling `IN_FLIGHT` before advancing, and self-fencing pods (§7.2). The residual limit is stated in A3.
2. **Consistency between Aurora and Kafka:** a transactional outbox for both results and the DLQ (§7.1).
3. **One consumer group per tenant:** kept, with at most 10 tenants and the cost stated. The tenant router is the documented evolution path (A2).
4. **Result semantics:** `REJECTED` and `PARKED` are non-terminal, with a binding status table. `resultId` is derived from `transitionSeq` (§8.2).
5. **Source ordering:** A1 is extended to cover business order, producer idempotence, and a preferred `customersequence` with regression and gap handling (§7.4).

The smaller improvements are covered as follows:
- 429s don't count as attempts (§7.3).
- The idempotency key is retained for at least 24 h (A3).
- Replay's effect on state and sequences is defined (§7.7).
- DLQ re-drive is defined, with the DLQ as an audit copy only (§7.7).
- Tenants are capped at 10 (A2).
- The buffer limit is 5,000 per partition per tenant group (§7.2).
- Template versions are resolved per A8.
- A long-blocked customer triggers an alert (§10).

## 11. Deliverables and repo

Repo layout (my call):
- `README.md`: index, assumptions summary, how to read the submission.
- `docs/brief.md`: the brief, transcribed verbatim. This is the checklist source for `06`.
- `docs/01-component-diagram.md`: one component diagram (Mermaid).
- `docs/02-normal-flow-sequence.md`: normal-flow sequence (Mermaid).
- `docs/03-poison-message-sequence.md`: the C123 poison-message sequence (Mermaid).
- `docs/04-event-contracts-and-json.md`: input envelope, result event, sample JSON (E1/E2/E3 plus one other-customer event), error codes, versioning, operator API excerpt, data models.
- `docs/05-system-design-explanation.md` and its PDF `docs/05-system-design-explanation.pdf`: **at most two pages** on ordering, scaling and recovery, plus a short section each on dedup and retry, rate limiting, DLQ, poison handling, replay and observability, security, and assumptions.
- `docs/06-requirement-mapping.md`: maps each design question, deliverable and evaluation criterion to where it is answered.
- `submission/Final-Submission.pdf`: every deliverable in one PDF, with the diagrams rendered.

**Git hygiene:**
- Conventional Commits (`docs:`, `chore:`, and so on).
- Work happens on branches and merges through PRs only.
- A versioned `.githooks/pre-push` blocks pushes to `main`, enabled with `core.hooksPath`.
- If the GitHub plan allows it, a branch-protection rule on `main` requires a PR.

## 12. Left to the builder

- Exact Mermaid layout and styling.
- Concrete UUIDs and timestamps in the sample JSON.
- The PDF tooling.
- Wording that keeps the explanation within two pages. Supporting detail moves to the other docs, never cut from the substance.
