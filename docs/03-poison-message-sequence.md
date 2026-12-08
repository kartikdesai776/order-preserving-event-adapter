# 3. Poison-Message Sequence: the Mandatory C123 Scenario

**Scenario (from the brief):** for customer C123, event E2 repeatedly fails validation after E1 succeeds, while E3 and 20,000 events for other customers are waiting.

**Policy:** strict per-customer order. E3 must not overtake E2, so it is **held**. Only C123 is parked; every other customer keeps its own lane and keeps flowing. The IDs match the sample JSON in [04](04-event-contracts-and-json.md). E5 for customer C456 stands in for the 20,000 unrelated events.

```mermaid
%%{init: {"sequence": {"wrap": true, "width": 170, "actorMargin": 30, "noteMargin": 6, "boxMargin": 6}}}%%
sequenceDiagram
  autonumber
  participant IN as MSK input topic (partition 17)
  participant L1 as Customer lane C123
  participant LX as Customer lanes for other customers (C456 and others)
  participant PM as Parked-customer manager
  participant DB as Aurora (delivery_ledger, parked_customer, parked_event, outbox)
  participant PR as External messaging provider
  participant OP as Outbox publisher
  participant K as MSK results + contact.events.dlq.v1
  participant OPS as Operator API (operator + approver)

  IN->>L1: E1 (C123, offset 2001)
  L1->>PR: validated, token, fenced IN_FLIGHT, POST Idempotency-Key E1
  PR-->>L1: 202 Accepted
  L1->>DB: ledger E1 DELIVERED + outbox DELIVERED result (transitionSeq 3)

  IN->>L1: E2 (C123, offset 2002)
  L1->>L1: Schema validator / transformer: TEMPLATE_PARAM_MISSING (deterministic, permanent: no retry loop)
  L1->>PM: park C123 with E2 as the blocking event
  PM->>DB: ONE TRANSACTION fenced by lease epoch 7
  Note right of DB: INSERT ledger E2 REJECTED (transitionSeq 2)<br/>INSERT parked_customer (C123, blocking E2)<br/>INSERT parked_event (E2)<br/>outbox: REJECTED result, terminal=false, parked<br/>outbox: DLQ audit copy with error headers
  DB-->>PM: COMMIT
  PM-->>L1: offset 2002 done, low watermark advances
  IN->>L1: E2 redelivered (at-least-once delivery)
  L1->>DB: dedup lookup: E2 already REJECTED and parked
  L1-->>IN: done, NOT re-validated (so "repeatedly fails" never becomes a retry storm)

  IN->>L1: E3 (C123, offset 2003)
  L1->>PM: C123 is parked, so hold E3 (E3 must not overtake E2)
  PM->>DB: ONE TRANSACTION: INSERT ledger E3 PARKED (transitionSeq 2) + INSERT parked_event (E3) + outbox PARKED result (terminal=false, blockedByEventId E2, reason HELD_BEHIND_BLOCKER)
  PM-->>L1: offset 2003 done, low watermark advances

  par Unrelated customers are never blocked by C123
    IN->>LX: E5 (C456) and 20,000 other events (offsets 2004 onwards, all partitions)
    LX->>PR: each in its own lane, within the tenant token bucket (about 90 rps)
    PR-->>LX: 202 Accepted
    LX->>DB: ledger DELIVERED + outbox results, offsets committed
  and Results for C123 published through the outbox
    OP->>DB: read unpublished rows in outbox_id order
    OP->>K: E2 REJECTED result, E2 DLQ copy to contact.events.dlq.v1, E3 PARKED result
  end

  Note over PM,OPS: Alerts: parked_customers > 0, oldest_parked_age > 15 min,<br/>customer_blocked_duration > 1 h (warn), > 4 h (escalate)
  OPS->>DB: GET /v1/tenants/tenant-retail-uk/parked/C123 (tenant-scoped RBAC, redacted: E2 blocking, E3 held)
  alt RETRY (template fixed in the provider catalog)
    OPS->>DB: POST .../parked/C123/retry, operator_audit row, parked_customer RELEASE_REQUESTED
    Note over L1: drain is run ONLY by the partition owner (epoch fenced), in kafka_offset order
    L1->>PR: E2 re-validated, POST Idempotency-Key eventId:releaseId (prior outcome known-final)
    PR-->>L1: 202 Accepted
    L1->>DB: ledger E2 REJECTED→IN_FLIGHT→DELIVERED (transitionSeq 4) + outbox result
  else REPLACE (corrected E2 payload, needs approver)
    OPS->>DB: POST .../parked/C123/replace + approver, original payload kept in operator_audit, RELEASE_REQUESTED
    L1->>PR: corrected E2 in E2's position, POST Idempotency-Key eventId:releaseId
    PR-->>L1: 202 Accepted
    L1->>DB: ledger E2 REJECTED→IN_FLIGHT→DELIVERED (transitionSeq 4) + outbox result
  else SKIP (needs approver)
    OPS->>DB: POST .../parked/C123/skip + approver, operator_audit row, RELEASE_REQUESTED
    L1->>DB: ledger E2 REJECTED→SKIPPED (terminal, transitionSeq 3) + outbox result, E2 is never sent
  end
  L1->>PR: E3 (next held event), POST Idempotency-Key E3
  PR-->>L1: 202 Accepted
  L1->>DB: ONE TRANSACTION: ledger E3 PARKED→IN_FLIGHT→DELIVERED (transitionSeq 4) + outbox, held queue empty, DELETE parked_customer
  Note over L1: C123 unparked, new C123 events flow live again
```

## Why the poison event is isolated

1. **Per-customer lanes.** C123 and C456 may share partition 17, but each has its own lane. The scheduler only ever blocks a **lane**, never a partition.
2. **Parking counts as done.** E2 and E3 are durably stored in `parked_event`, so their offsets count as done and the partition low watermark keeps advancing. The 20,000 other events are neither re-read nor stuck behind C123.
3. **Every later C123 event is held.** The parked check runs before any provider call, so E3 and anything after it go to `parked_event` and can't overtake E2.
4. **Ordered, single-owner drain.** Only the partition owner drains, in `kafka_offset` order, fenced by the lease epoch. Live C123 events keep appending until the held queue is empty, and unparking happens in the same transaction as the emptiness check.
5. **No retry storm.** A validation failure is deterministic, so E2 is validated once. Broker redeliveries are dedup hits, and E2 is only processed again after an operator RETRY or REPLACE.
6. **Results are never lost.** REJECTED, PARKED and the DLQ copy are written to the outbox in the same transaction as the state change. `REJECTED` and `PARKED` are non-terminal (`terminal=false`), and later transitions have a higher `transitionSeq`.

**Zombie-owner fence.** Every parking transaction includes `AND epoch = 7`. If partition 17 has moved to a new owner (epoch 8), a late "park E2" from the old pod fails and its offset stays uncommitted. The new owner re-reads E2 and parks it itself before it reads E3.

**Bounds.** At most 10,000 held events per customer (soft cap: page, never drop) and 500k rows per tenant (hard cap: only that tenant pauses). A provider outage never parks anyone; that backlog stays in Kafka.

**Timing.** Reading the 20,000 events takes well under a second. Delivery is set by the provider rate: about 220 s if all 20,000 belong to C123's tenant and it has no other traffic, about 22 s if they are spread across 10 tenants. C123 adds nothing to either figure.

## Operator runbook: telling the failure types apart

| Symptom | Signals to check | Likely cause | Action |
|---|---|---|---|
| `parked_customers` rising, `validation_failures_total` rising, DLQ rate up | Top `reason.code` and `templateId` in `GET /v1/tenants/{tenantId}/parked` | Invalid events, often one bad template deploy | Fix the template or the producer, then a bulk `parked:retry` filtered by `reasonCode` and `templateId` (dry run first) |
| `consumer_lag_seconds` rising, token bucket saturated at 90 rps, few 429s | Lag per tenant group vs inflow | Backlog: demand above the tenant's rate | None if it drains (`backlog / (90 − tenant inflow)`); if sustained above 90/s, raise the provider quota (A2) |
| `provider_responses_total{429}` rising or `circuit_state` open | 429 ratio, `Retry-After`, probe results | Provider throttling or outage | No action on events; nothing is parked. Contact the provider if the circuit is open more than 5 min |
| One customer blocked more than 1 h | `customer_blocked_duration`, `GET .../parked/{customerId}` | A single poison event (as C123/E2) | RETRY after a fix, or REPLACE or SKIP with an approver |
| Outbox oldest row more than 60 s | Outbox age and size vs the 250,000 cap | Kafka publication failing | Check MSK health; consumption pauses at 80% of the cap automatically |

Dashboards: one per tenant group, showing lag, token use, the response mix, circuit state, parked customers by reason, and outbox age.
