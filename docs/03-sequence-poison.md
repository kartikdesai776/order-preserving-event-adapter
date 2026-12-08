# 3. Poison-Message Sequence: the Mandatory C123 Scenario

**Scenario (from the brief):** for customer C123, event E2 repeatedly fails validation after E1 succeeds, while E3 and 20,000 events for other customers are waiting.

**Policy:** strict per-customer order. E3 is **held behind E2**. C123 is parked until an operator RETRIES, REPLACES or SKIPS E2. Every other customer keeps flowing.

```mermaid
sequenceDiagram
  autonumber
  participant IN as MSK crm.contact-events.v1
  participant AD as Adapter (partition owner, epoch 7)
  participant DB as Aurora (ledger, parked_customer, parked_event, outbox)
  participant PR as Provider API
  participant OB as Outbox publisher
  participant K as MSK results + contact.events.dlq.v1
  participant OP as Operator + approver

  IN->>AD: E1 (C123, offset 2001)
  AD->>PR: validated, token, fenced IN_FLIGHT, POST Idempotency-Key E1
  PR-->>AD: 202 Accepted
  AD->>DB: ledger E1 DELIVERED + outbox result (transitionSeq 3)

  IN->>AD: E2 (C123, offset 2002)
  AD->>AD: validate: TEMPLATE_PARAM_MISSING (permanent, no retry loop)
  AD->>DB: BEGIN (WHERE lease epoch = 7)
  Note right of DB: ledger E2 REJECTED (version 2)<br/>INSERT parked_customer(C123, blocking = E2)<br/>INSERT parked_event(E2)<br/>outbox: REJECTED result (terminal=false, parked=true, transitionSeq 2)<br/>outbox: DLQ audit copy with error headers
  AD->>DB: COMMIT
  AD->>AD: offset 2002 done, low watermark advances

  IN->>AD: E3 (C123, offset 2003)
  AD->>AD: C123 is parked, so hold (never sent ahead of E2)
  AD->>DB: BEGIN, INSERT parked_event(E3), outbox: PARKED result (terminal=false, blockedByEventId = E2), COMMIT
  AD->>AD: offset 2003 done, low watermark advances

  par Other customers are never blocked
    IN->>AD: 20,000 events for other customers (offsets 2004 onwards, same and other partitions)
    AD->>PR: delivered through their own lanes at about 90 rps (about 220 s)
    AD->>DB: ledger DELIVERED + outbox results, offsets committed
  and Outbox publication
    OB->>DB: read unpublished rows in outbox_id order
    OB->>K: E2 REJECTED result, E2 DLQ copy to contact.events.dlq.v1, E3 PARKED result
  end

  Note over AD,OP: Alerts: parked_customers > 0, oldest_parked_age > 15 min,<br/>customer_blocked_duration > 1 h (warn), > 4 h (escalate)
  OP->>AD: GET /v1/tenants/tenant-retail-uk/parked/C123 (tenant-scoped RBAC, redacted view: E2 blocking, E3 held)
  alt RETRY (template or config fixed)
    OP->>AD: POST /v1/tenants/tenant-retail-uk/parked/C123/retry
    AD->>DB: operator_audit row, parked_customer state RELEASE_REQUESTED
    Note over AD: Only the partition owner drains (fenced by epoch 7)
    AD->>PR: E2 re-validated, token, POST Idempotency-Key eventId:releaseId (prior outcome known-final)
    PR-->>AD: 202 Accepted
    AD->>DB: ledger E2 REJECTED→IN_FLIGHT→DELIVERED (transitionSeq 4) + outbox result
  else REPLACE (corrected E2 prime, needs approver)
    OP->>AD: POST /v1/tenants/tenant-retail-uk/parked/C123/replace {eventId E2, correctedPayload, reason} + approver
    AD->>DB: operator_audit row, parked_customer state RELEASE_REQUESTED
    AD->>PR: E2 prime validated, token, POST Idempotency-Key eventId:releaseId
    PR-->>AD: 202 Accepted
    AD->>DB: ledger E2 REJECTED→IN_FLIGHT→DELIVERED (transitionSeq 4) + outbox result
  else SKIP (needs approver)
    OP->>AD: POST /v1/tenants/tenant-retail-uk/parked/C123/skip {eventId E2, reason} + approver
    AD->>DB: operator_audit row, E2 REJECTED→SKIPPED (terminal, transitionSeq 3) + outbox result, RELEASE_REQUESTED
    Note over AD: E2 is never sent, the drain goes straight to E3
  end

  AD->>PR: E3, POST Idempotency-Key E3
  PR-->>AD: 202 Accepted
  AD->>DB: ledger E3 DELIVERED + outbox, held queue empty, DELETE parked_customer (same transaction)
  Note over AD: C123 unparked, new C123 events flow live again
```

## Why ordering holds

1. All of C123's events are in one partition (key = customerId), and one owner processes them in a single lane.
2. Once C123 is parked, the lane routes **every** later C123 event (E3 onwards) to `parked_event`. The parked check comes before any provider call.
3. A release drains held events strictly in `kafka_offset` order, and only the partition owner does it. Live C123 events keep appending until the held queue is empty, and unparking happens in the same transaction as the emptiness check.
4. Parked events count as "done" for offset commits, so the low watermark advances and the other 20,000 events are never stuck behind C123.
5. **"Repeatedly fails" never becomes a retry storm.** Validation failure is deterministic, so E2 is validated once and parked. If the broker redelivers E2 (at-least-once delivery), the ledger dedup finds E2 already `REJECTED` and parked, and the redelivery is acknowledged without re-validating and without touching the lane. E2 runs again only when an operator RETRY or REPLACE asks for it.
6. `REJECTED` and `PARKED` are **non-terminal** (`terminal=false`). Later transitions get a higher `transitionSeq` and a new `resultId`, so consumers always see the latest state.

## Zombie-owner fence

Every parking transaction includes `AND epoch = 7`. If the partition moved to a new owner (epoch 8) while the old pod was paused, the old pod's late "park E2" fails and its offset stays uncommitted. The new owner re-reads E2, parks it itself, and only then reads E3. E3 can never overtake E2.

## Bounds

At most 10,000 held events per customer (soft cap: page, never drop) and 500k rows per tenant (hard cap: only that tenant pauses). Only individually stuck customers reach Aurora. A provider outage never parks anyone; that backlog stays in Kafka.
