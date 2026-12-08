# 2. Normal-Flow Sequence: E1 for Customer C123 Is Delivered

The participants use the same component names as [01](01-component-diagram.md). The event is E1 (`id = 0193f1a0-0001-7000-8000-000000000e01`, customer C123, tenant `tenant-retail-uk`), the same event as the sample JSON in [04](04-event-contracts-and-json.md).

```mermaid
%%{init: {"sequence": {"wrap": true, "width": 170, "actorMargin": 30, "noteMargin": 6, "boxMargin": 6}}}%%
sequenceDiagram
  autonumber
  participant CRM as CRM (Out of scope)
  participant IN as MSK input topic crm.contact-events.v1
  participant AD as Adapter lane for C123 (consumer group, lane, validator, transformer)
  participant DB as Aurora PostgreSQL (delivery_ledger, outbox)
  participant RL as Rate limiter (ElastiCache Redis)
  participant PR as External messaging provider
  participant OP as Outbox publisher
  participant RS as MSK contact.delivery-results.v1

  CRM->>IN: publish E1 (key C123, idempotent producer, acks=all)
  IN-->>CRM: ack: E1 stored at partition 17, offset 2001
  IN->>AD: group contact-adapter.tenant-retail-uk poll returns E1 (partition owner, lease epoch 7). The group reads all 48 partitions, other tenants' events are marked done unprocessed
  AD->>AD: Schema validator: envelope + data vs Glue Schema Registry, extract canonical id
  AD->>DB: Dedup / delivery-ledger lookup by id
  DB-->>AD: no row, so a new event
  AD->>AD: C123 not parked, Event transformer: Template catalog cache (appt_reminder@7), consent GRANTED, build provider request
  AD->>RL: take 1 token (tenant bucket 90 rps, burst 10)
  RL-->>AD: granted
  AD->>DB: fenced write: ledger E1 RECEIVED (version 1), then IN_FLIGHT (version 2), dispatchSeq 12, WHERE lease epoch = 7
  DB-->>AD: ok, fence passed, dispatch allowed
  AD->>PR: POST /v1/messages, Idempotency-Key E1 id, traceparent, OAuth2 bearer
  alt 429 Too Many Requests (throttling, not a failure)
    PR-->>AD: 429, Retry-After 2
    AD->>RL: AIMD halves the tenant rate, attempt NOT counted
    AD->>PR: after Retry-After and a new token, the same request with the same Idempotency-Key
  end
  PR-->>AD: HTTP 202 Accepted, messageId msg_8f2d91c4
  AD->>DB: ONE TRANSACTION (fenced by epoch 7): ledger IN_FLIGHT→DELIVERED (version 3) + INSERT outbox row (DELIVERED result, transitionSeq 3)
  DB-->>AD: COMMIT ok, the outcome is now durable
  par Offset commit (depends only on the Aurora COMMIT)
    AD->>AD: mark offset 2001 done, advance the partition low watermark
    AD->>IN: commit offset (up to the low watermark)
  and Result publication (asynchronous, guaranteed by the outbox)
    OP->>DB: read unpublished outbox rows for partition 17, ORDER BY outbox_id
    OP->>RS: publish DELIVERED result, CloudEvents id = UUIDv5(E1:3), key C123
    RS-->>OP: ack (acks=all, idempotent producer)
    OP->>DB: mark row published (batch-deleted within 15 min)
  end

  alt Unclean rebalance while E1 is IN_FLIGHT (old pod lost its lease)
    Note over AD: new owner: epoch bumped to 8, finds ledger E1 still IN_FLIGHT, C123's next event is NOT dispatched yet
    AD->>PR: reconcile: re-POST E1 with the same Idempotency-Key and dispatchSeq
    PR-->>AD: 409 IDEMPOTENCY_IN_PROGRESS (the old request is still executing), so wait and re-poll (not an attempt)
    PR-->>AD: 202 with the original outcome (provider P1, P2)
    Note over AD: only now, with E1 accepted, may E2 be dispatched (provider P3)
  end
```

## How the transaction, the outbox and the offset relate

| Step | Durable where | What a crash at this point causes |
|---|---|---|
| Fenced `→ IN_FLIGHT` write | Aurora | Redelivery or a new owner finds `IN_FLIGHT` and **reconciles to a final outcome** with the same `Idempotency-Key` before the customer's next event. |
| Provider 2xx, not yet recorded | Provider only | Same as above. The provider returns the original outcome (P1), so no duplicate is sent. |
| **Aurora COMMIT** (ledger + outbox row) | Aurora | Nothing is lost. The outbox row will be published, and redelivery of E1 is a dedup hit. |
| Offset commit | Kafka consumer offsets | It needs only the Aurora COMMIT, never the publish. A crash before the offset commit means E1 is redelivered and deduplicated. |
| Outbox publish | `contact.delivery-results.v1` | At-least-once. A re-publish carries the same CloudEvents `id` (`UUIDv5(E1:3)`), so consumers dedup it. |

## Narrative

1. **Publish and consume.** The CRM publishes E1 keyed by customerId. The partition owner polls it, with auto-commit off.
2. **Schema validation** comes first, because the canonical `id` must be parsed before the ledger lookup. Then the **dedup lookup** in `delivery_ledger`.
3. **Transform.** Template version from the catalog, then placeholders, then consent `GRANTED`.
4. **Throttle.** One token per HTTP attempt. A 429 honours `Retry-After`, halves the rate, and isn't counted as an attempt.
5. **Fence, then dispatch.** Without the current lease epoch, `→ IN_FLIGHT` fails and nothing is sent.
6. **Record.** The ledger transition and the outbox row commit together in one transaction. The versions run RECEIVED 1, IN_FLIGHT 2, DELIVERED 3, so the result has transitionSeq 3.
7. **Commit and publish** run independently. The offset commit needs the low watermark; publication needs only the outbox.
8. **Rebalance.** E2 is never dispatched until E1 has a final outcome. The ordering guarantee is conditional on provider properties P1–P3 ([05 Assumptions](05-system-design-explanation.md#assumptions)).
