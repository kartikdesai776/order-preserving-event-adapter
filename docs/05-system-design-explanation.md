# Contact Event Adapter: Ordering, Scaling and Recovery

**Scope:** one integration service between Kafka (Amazon MSK) and the provider, plus its immediate dependencies (Aurora, Redis, Glue Schema Registry, Secrets Manager/KMS). The CRM and provider are not redesigned. Detail is in [01](01-component-diagram.md), [02](02-normal-flow-sequence.md), [03](03-poison-message-sequence.md) and [04](04-event-contracts-and-json.md).

## Ordering

- **Key = customerId** on `crm.contact-events.v1` (**48 partitions**, fixed up front because repartitioning remaps keys). Each customer's events sit in one partition, in the order the CRM appended them (A1).
- **Per-customer lanes.** The partition owner fans the partition out into one lane per customer, with at most one in-flight event per customer, and runs customers in parallel. Offsets are committed at the **low watermark**: the highest offset with every earlier event *done*, meaning its outcome is committed in Aurora (delivered, suppressed, rejected or parked).
- **Parking, not blocking.** When an event can't progress (permanent failure, or retries exhausted), its customer is parked. The blocking event and **every later event for that customer** go to `parked_event` and count as done. The partition keeps moving; only that customer waits. On release, the owner drains held events in offset order, and unparks in the same transaction that finds the queue empty.
- **Rebalance protocol.** A DB lease can't stop an HTTP request that is already in flight, so four rules work together:
  1. A `CooperativeSticky` hand-off: the old owner stops dispatching, waits for in-flight requests (≤ 6 s), commits, and releases its lease.
  2. An **epoch** fence on every state transition, including `→ IN_FLIGHT`, so a pod without the lease can't dispatch.
  3. The new owner must **reconcile** any `IN_FLIGHT` event by re-sending it with the same `Idempotency-Key` before sending that customer's next event.
  4. Pods self-fence after 10 s without a lease heartbeat.

  Provider acceptance order is therefore E1 → E2 even when a stale request is still on the wire. **The residual limit:** this relies on the provider honouring idempotency keys for at least 24 h (A3). If the provider has a sequence or fencing token, we send `customersequence` so the destination enforces order too.
- **Source checks** (with `customersequence`): a known event at or below the last accepted sequence is a duplicate; an unknown one is `SEQUENCE_REGRESSION` (park); gaps are only counted.

## Scaling

| Concern | Decision |
|---|---|
| Throughput ceiling | The provider allows 100 requests/s per tenant. We run at **90 rps** (burst 10), using a Redis token bucket per tenant shared by all pods. Every attempt costs a token, and 429 triggers AIMD. |
| Consumers | 4–12 pods, scaled on lag; about 180 in flight (90 rps × 2 s p99), about 64 per pod. |
| Tenant isolation | One consumer group per tenant (`contact-adapter.<tenantId>`), so a throttled tenant pauses only itself. At most 10 tenants (about 10 MB/s of extra reads). Above that, a tenant router feeding per-tenant topics keyed by customerId. |
| Burst (3,000/s for 2 min) | About 360k events of lag; drain time = **backlog / (90 − tenant inflow)**, about 67 min if otherwise quiet. |
| Outage (30 min) | Up to about 1.8M events (about 2 GB) wait in Kafka; the circuit opens, partitions pause, nothing is parked or dead-lettered. |
| Peak and sustained demand | The aggregate ceiling is 10 tenants × 90 = **900 rps**, below the 1,000/s peak. The excess of the peak becomes Kafka lag and drains once each tenant's inflow is under 90/s. If a tenant averages 90/s or more over the long run, no adapter can keep up; that needs a higher provider quota. It is stated, and lag-time alerts catch it well before retention is at risk. |

**Back-pressure without an uncontrolled queue.** In memory, each partition holds at most 5,000 records per tenant group; when full, the partition is `pause()`d and the backlog stays in Kafka, which is bounded and monitored. Aurora only holds *individually stuck* customers: a soft cap of 10,000 events per customer (page, never drop) and a hard cap of 500k per tenant (that tenant pauses). A hot customer stuck in retry spills to the parked store after 100 buffered events. Outbox rows are deleted 24 h after publish and are bounded by the provider rate.

## Recovery

| Failure | Handling |
|---|---|
| Broker redelivery | Ledger dedup by eventId: terminal or parked means done, nothing re-sent. A different payload hash is `DUPLICATE_CONFLICT` (page). |
| Timeout, 5xx, 409 | In-lane back-off 1 s, 2 s, 4 s … 60 s cap, full jitter, 8 attempts or 10 min; then park (`RETRY_EXHAUSTED`), auto-retried every 5 min for up to 24 h. |
| 429 | Honour `Retry-After`; AIMD halves the tenant's rate; **not** counted as an attempt. |
| Outage | Circuit opens at > 50% failures of ≥ 20 calls in 30 s; a half-open probe every 30 s. The retry budget is **frozen** while open, so nobody is parked. |
| Crash mid-flight | Still `IN_FLIGHT`: reconcile with the same `Idempotency-Key`. Aurora → Kafka via a transactional **outbox** (ledger, result and DLQ rows commit together); duplicates share `resultId = UUIDv5(eventId:transitionSeq)`. |
| Permanent failure | `REJECTED` (non-terminal), customer parked, DLQ audit copy (never consumed into the provider). |

**The C123 scenario.** E1 is delivered. E2 fails validation (`TEMPLATE_PARAM_MISSING`) and is never retried. In one epoch-fenced transaction, E2 becomes `REJECTED`, C123 is parked, and the result and DLQ rows go into the outbox. E3 is held (`PARKED`, `blockedByEventId=E2`), and broker redeliveries of E2 are dedup hits. The 20,000 other events flow at 90 rps (about 220 s). Alerts fire at 15 min (oldest parked) and at 1 h and 4 h (customer blocked). An operator then RETRIES, REPLACES or SKIPS E2; REPLACE and SKIP need an approver, and all three are audited. The owner then drains E2 and E3 in order, and new results carry a higher `transitionSeq`.

**Replay.** The only re-drive path is a parked RETRY or REPLACE, per customer or in bulk (`parked:retry` by template or reason, for a mass poisoning). Operator releases of a known-final outcome use `Idempotency-Key = eventId:releaseId`, so the provider doesn't return a cached 4xx. A time-range replay can be `results-only` (re-emit the stored result) or `redeliver` (approver plus a dry run, `Idempotency-Key = eventId:replayId`). It parks the affected customers first and lets the owner drain them, so it never interleaves with live events. Replay is capped at 20% of the tenant's tokens.

## Security

**Identity:** IRSA workload identity; MSK IAM auth with least-privilege ACLs (only the CRM principal can produce). **Provider:** per-tenant OAuth2 client credentials in Secrets Manager (rotated), TLS 1.2+ from a fixed egress IP. **Validation:** schema registry, `source` allowlist, size caps. **Sensitive data:** `parameters` PII never logged; KMS encryption at rest; DLQ and parked data restricted, 30-day retention. **Operators:** SSO with RBAC, four-eyes approval for REPLACE, SKIP and redelivery; `operator_audit` is append-only.

## Observability

**Correlation:** `traceparent` and `correlationId` run end to end; every log line carries eventId, customerId, tenantId, partition, offset and attempt.

| Signal | Backlog | Provider throttling or outage | Invalid events |
|---|---|---|---|
| `consumer_lag_seconds` | rising | rising | flat |
| Token bucket | saturated at 90 rps | below target (AIMD) | normal |
| `provider_responses_total{429,5xx}`, `circuit_state` | ~0, closed | rising, or open | ~0 |
| `parked_customers`, `validation_failures_total`, DLQ rate | flat | flat | rising |

**Alerts:** lag > 5 min warn, > 30 min page; circuit open > 5 min page; 429s > 1% or persisting > 5 min warn; oldest parked > 15 min page; customer blocked > 1 h warn, > 4 h escalate; outbox oldest unpublished > 60 s page; parked store > 80% of cap warn; `DUPLICATE_CONFLICT` page; `SEQUENCE_REGRESSION` and fencing rejections warn.

## Assumptions

**A1** The CRM keys by customerId, publishes in business order with an idempotent producer, and ideally sends `customersequence`. **A2** `tenantid` is in each event; at most 10 tenants; each tenant averages under 90/s. **A3** The provider honours `Idempotency-Key` for at least 24 h; without it, delivery is at-least-once and a rare rebalance could reorder events. **A4** Recipient resolved from customerId or `parameters`. **A5** Kafka retention ≥ 7 days. **A6** `DELIVERED` = provider 2xx. **A7** Order = Kafka offset within a key. **A8** Template version from the catalog, or pinned by `templateversion`.
