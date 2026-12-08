# 2. Normal-Flow Sequence

The happy path for one event, E1 for customer C123, through consume → validate/transform → throttle → deliver → result publication. Two `alt` blocks show the two non-failure variations every reviewer asks about: provider throttling (429) and a partition rebalance.

```mermaid
sequenceDiagram
  autonumber
  participant IN as MSK crm.contact-events.v1
  participant AD as Adapter lane (partition owner, epoch 7)
  participant SR as Glue Schema Registry
  participant DB as Aurora (delivery_ledger, outbox)
  participant RL as Redis token bucket (tenant)
  participant PR as Provider API
  participant OB as Outbox publisher
  participant RS as MSK contact.delivery-results.v1

  IN->>AD: poll: E1 (key C123, offset 1001, traceparent)
  AD->>DB: SELECT delivery_ledger WHERE event_id = E1
  DB-->>AD: not found (new event)
  AD->>AD: customer C123 parked? no
  AD->>SR: resolve schema (cached)
  AD->>AD: validate schema, template (catalog, A8), params, consent = GRANTED
  AD->>AD: transform to provider request
  AD->>RL: take 1 token (90 rps, burst 10)
  RL-->>AD: granted
  AD->>DB: INSERT ledger E1 RECEIVED (version 1), then RECEIVED→IN_FLIGHT (version 2), WHERE lease epoch = 7
  DB-->>AD: ok (fence passed)
  AD->>PR: POST /v1/messages, Idempotency-Key: E1, traceparent, OAuth2
  alt 429 Too Many Requests
    PR-->>AD: 429, Retry-After: 2
    AD->>RL: AIMD: halve tenant rate (attempt NOT counted)
    AD->>AD: wait Retry-After, then take a token and re-POST with same Idempotency-Key
  end
  PR-->>AD: 202 Accepted, providerMessageId
  AD->>DB: BEGIN: ledger IN_FLIGHT→DELIVERED (version 3, epoch 7), INSERT outbox result (transitionSeq 3), COMMIT
  DB-->>AD: committed
  AD->>AD: mark offset 1001 done, advance low watermark
  AD->>IN: commit offset up to the low watermark
  OB->>DB: SELECT unpublished outbox rows ORDER BY outbox_id
  OB->>RS: publish DELIVERED result (resultId = UUIDv5(E1:3), key C123)
  RS-->>OB: ack (acks=all, idempotent producer)
  OB->>DB: mark outbox row published

  alt Partition rebalance while an event is IN_FLIGHT
    Note over AD: old owner: onPartitionsRevoked: stop dispatch, wait for in-flight (≤ 5 s + 1 s), commit outcomes and low watermark, release lease
    Note over AD: new owner: bump epoch to 8, load parked customers, find ledger rows still IN_FLIGHT
    AD->>PR: reconcile: re-POST the same event with the same Idempotency-Key
    PR-->>AD: original outcome (deduplicated by the provider)
    Note over AD: only then dispatch the customer's next event
  end
```

## Narrative

1. **Consume.** The partition owner polls E1. Auto-commit is off.
2. **Dedup.** The ledger has no row for `eventId`, so this is a new event. A terminal row would mean the event is skipped and marked done, because its result is already in the outbox.
3. **Parked check.** If C123 were parked, E1 would be held instead (see [03](03-sequence-poison.md)).
4. **Validate and transform.** Schema from the registry, then template version, channel, placeholders, size and consent.
5. **Throttle.** Every HTTP attempt costs one token from the tenant's bucket.
6. **Fence, then dispatch.** The `→ IN_FLIGHT` write is conditional on the lease epoch, so a pod that has lost its lease can't send.
7. **Deliver.** `Idempotency-Key = eventId` makes resends safe. A 429 honours `Retry-After`, halves the tenant's rate, and **doesn't count as an attempt**.
8. **Record.** One transaction writes the ledger transition and the outbox row (`transitionSeq = version`). The versions run RECEIVED 1, IN_FLIGHT 2, DELIVERED 3, so E1 is delivered at transitionSeq 3.
9. **Commit.** The offset is committed at the low watermark once the outcome is durable in Aurora.
10. **Publish.** The outbox publisher emits the result in `outbox_id` order. A duplicate after a crash carries the same `resultId`.
11. **Rebalance.** A cooperative hand-off plus epoch fencing, then reconcile `IN_FLIGHT` before advancing. This keeps E1 accepted before E2, even if an old HTTP request was still on the wire.
