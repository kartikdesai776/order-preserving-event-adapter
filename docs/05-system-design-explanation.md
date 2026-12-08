# Contact Event Adapter: Ordering, Scaling and Recovery

**Scope:** the adapter between Amazon MSK and the provider, plus its immediate dependencies; the CRM and provider are not redesigned. Detail: [01](01-component-diagram.md)–[04](04-event-contracts-and-json.md).

## Ordering

- **Key = customerId** on `crm.contact-events.v1` (**48 partitions**, fixed because repartitioning remaps keys). Each customer's events sit in one partition in the order the CRM appended them (A1).
- **Per-customer lanes.** The partition owner gives each customer a lane with one event in flight, and runs customers in parallel. Offsets are committed at the **low watermark**: the highest offset whose predecessors are all *done*, meaning their outcome is committed in Aurora.
- **Park, don't block.** A permanent failure or exhausted retries parks only that customer. The blocking event and **every later event for that customer** go to `parked_event` and count as done, so the partition keeps moving. On release, the owner drains the held events in offset order and unparks in the same transaction that finds the queue empty.
- **Rebalance.**
  1. A `CooperativeSticky` hand-off: the old owner stops dispatching, waits for its in-flight requests (≤ 6 s), commits and releases its lease.
  2. An **epoch** fence on every transition, so a pod without the lease can't dispatch.
  3. The new owner must **reconcile** each `IN_FLIGHT` event to a *final* outcome before sending that customer's next event: it re-sends with the same `Idempotency-Key`, and on `409 IDEMPOTENCY_IN_PROGRESS` it waits and re-polls.
  4. Pods self-fence after 10 s without a heartbeat.

  A client timeout doesn't stop a request already executing inside the provider, so **provider ordering is conditional**, not absolute. It holds if the provider meets **P1** (keys retained ≥ 24 h, a repeat returns the original outcome), **P2** (a concurrent duplicate key is never processed in parallel) and **P3** (2xx acceptance order is per-recipient dispatch order). With **P4**, a sequence token, we send `dispatchSeq` and the provider enforces order itself. **Without P2, the residual risk** is one duplicate or reorder per affected customer per *unclean* rebalance.

## Scaling

| Concern | Decision |
|---|---|
| Rate limit and tenants | The provider allows 100 requests/s per tenant; we use **90 rps** (burst 10) from a shared Redis token bucket, one token per HTTP attempt, AIMD on 429. One consumer group per tenant (`contact-adapter.<tenantId>`, at most 10) reads **all 48 partitions** of the shared topic, processes only its own tenant's events and marks the others done unprocessed, so a throttled tenant pauses only itself. Trade-off: up to 10× Kafka reads (~10k records/s at peak); a tenant router could remove this as a future optimisation (not in the current design). |
| Peak vs sustained | 1,000/s is a **temporary peak**. The aggregate ceiling is 10 × 90 = **900 rps**. **Sustained** aggregate demand must stay < 900/s, and each tenant < 90/s; else a higher quota is needed (lag alerts). |
| Burst (3,000/s for 2 min) | 360,000 events arrive. **All on one tenant:** 10,800 delivered (90/s), **backlog ≈ 349,200**, ~65 min to drain if otherwise idle. **Even over 10 tenants** (300/s in, 90/s out each): **≈ 252,000** in aggregate. Drain: **backlog / (90 − tenant inflow)**. |
| Outage (30 min) | Circuit opens, partitions pause; nothing is parked, dead-lettered or written to the outbox. Worst case in Kafka: **1.8M** events (~2 GB) at the 1,000/s peak, **2.04M** (~2.1 GB) with an overlapping burst; 7-day retention. Drains at **backlog / (900 − aggregate inflow)** (per tenant: 90 − tenant inflow), e.g. ~85 min at 500/s. |
| 20,000 others | Reading them takes under 1 s. Delivery takes about 220 s if all are on C123's tenant, or about 22 s if spread over 10 tenants. C123 adds nothing to either. |

**Back-pressure without an uncontrolled queue.** Memory is capped at 5,000 records per partition, and a customer with more than 100 buffered events behind a retry is spilled to the parked store; a full partition is paused and its backlog stays in Kafka, bounded and alerted. Aurora holds only *individually stuck* customers: 10,000 events per customer (soft cap: page, never drop) and 500k per tenant (hard cap: that tenant pauses). The **outbox** is capped at **250,000** unpublished rows per tenant; a rejected event writes 2 rows and needs no token (~2,000 rows/s in a mass validation failure), so consumption pauses at 80%. Rows are never discarded; published rows are deleted within 15 min ([04 §4.10](04-event-contracts-and-json.md#410-data-models-aurora-postgresql-pseudo-ddl)).

## Recovery

| Failure | Handling |
|---|---|
| Broker redelivery | Dedup by the canonical CloudEvents `id` in `delivery_ledger`: a terminal or parked event is done and not re-sent. Same id with a different payload is `DUPLICATE_CONFLICT`: page and DLQ copy, no ledger change, no result. |
| Timeout, 5xx | In-lane back-off 1 s up to 60 s, full jitter, 8 attempts or 10 min; then park (`RETRY_EXHAUSTED`), auto-retried every 5 min until 24 h after the first send (P1). |
| 429 / 409 | 429: honour `Retry-After`, AIMD, not an attempt. 409 is classified by provider code: in progress → re-poll, not an attempt; key reused with a different payload → `IDEMPOTENCY_CONFLICT`, page; a business conflict or unknown → permanent, park. |
| Outage | The circuit opens at > 50% failures of ≥ 20 calls in 30 s, with a probe every 30 s. The retry budget is **frozen** while it's open. |
| Crash | `IN_FLIGHT` is reconciled with the same key. The ledger, result and DLQ rows commit in one **outbox** transaction, so a re-publish keeps `id = UUIDv5(eventId:transitionSeq)`. |
| Permanent failure | `REJECTED` (non-terminal), park the customer, DLQ audit copy (never consumed into the provider). |

**C123.** E1 is `DELIVERED`. E2 fails `TEMPLATE_PARAM_MISSING` and is never retried. One epoch-fenced transaction makes E2 `REJECTED`, parks C123 and writes the result and DLQ rows to the outbox. E3 is held (`PARKED`, blocked by E2); E2 redeliveries are dedup hits; other lanes keep flowing. Alerts at 15 min, 1 h and 4 h. After the operator decides, the owner drains E2 then E3 and unparks C123.

**Replay and release** (tenant-scoped, audited, single and **bulk**; all through the owner's ordered drain, ≤ 20% of tokens):
- **RETRY** re-sends the original: `eventId` if the outcome is unknown (within 24 h of the first send), `eventId:releaseId` if it was known-final.
- **REPLACE** sends a corrected payload in E2's position; **SKIP** marks it `SKIPPED` (both need an approver). With an unknown outcome both return `409 OUTCOME_UNKNOWN` (RETRY first); after 24 h any resend or skip needs an acknowledged, audited risk.
- **REDELIVER** re-sends a completed event (approver, dry run, key `eventId:replayId`). The ledger stays `DELIVERED`; a new `DELIVERED` result carries `replayId`. The replay job only writes `replay_request` rows; the owner parks and drains.

## Security

- **Identity:** IRSA; MSK IAM auth with least-privilege ACLs (only the CRM principal produces). **Provider:** per-tenant OAuth2 credentials in Secrets Manager, TLS 1.2+, fixed egress IP. **Validation:** schema registry, `source` allowlist, size caps.
- **Data:** PII in `parameters` is never logged. KMS encryption at rest. Parked and DLQ data are restricted. DLQ copies and resolved rows are kept 30 days; parked rows are exempt until released, never expired.
- **Operators:** SSO with tenant-scoped RBAC, four-eyes approval for REPLACE, SKIP and REDELIVER, and an append-only `operator_audit`.

## Observability

`traceparent` and `correlationId` run end to end; logs carry the event id, customerId, tenantId, partition, offset and attempt.

| Signal | Backlog | Provider throttling / outage | Invalid events |
|---|---|---|---|
| `consumer_lag_seconds` / token bucket | rising / saturated at 90 rps | rising / below target | flat / normal |
| `provider_responses_total{429,5xx}`, `circuit_state` | ~0, closed | rising, or open | ~0 |
| `parked_customers`, `validation_failures_total`, DLQ rate | flat | flat | rising |

**Alerts:** lag > 5 min warn, > 30 min page; circuit open > 5 min page; 429s > 1% warn; oldest parked > 15 min page; customer blocked > 1 h warn, > 4 h escalate; outbox oldest > 60 s warn, > 300 s or 50% of cap page; parked store > 80% warn; `DUPLICATE_CONFLICT` / `IDEMPOTENCY_CONFLICT` page.

## Assumptions

**A1** The CRM keys by customerId and publishes in business order (idempotent producer; `customersequence` preferred). **A2** `tenantid` on every event; ≤ 10 tenants; sustained demand < 90/s per tenant and < 900/s overall. **A3** The provider meets P1–P3 (residual risk above). **A4** Recipient resolved from customerId or `parameters`. **A5** Kafka retention ≥ 7 days. **A6** `DELIVERED` = provider 2xx. **A7** Order = Kafka offset within a key. **A8** Template version from the catalog, or pinned by `templateversion`.
