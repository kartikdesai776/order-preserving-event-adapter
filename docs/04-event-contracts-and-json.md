# 4. Contracts: Input Envelope, Delivery-Result Event, Sample JSON, Data Models

All IDs are UUIDs and all timestamps are RFC 3339 UTC. **Identity rule:** a CloudEvent's `id` is its canonical identifier and is never duplicated inside `data`. Inputs are referred to by their `id` (the eventId); results by their `id` (the resultId), and they reference the input through `data.eventId`. The sample values are illustrative but internally consistent: each result's `eventId`, `customerId` and `correlationId` match its input.

## 4.1 Input event envelope: `com.crm.contact.requested` v1

The format is CloudEvents 1.0 in structured JSON mode. Topic: `crm.contact-events.v1`. Kafka key: `customerId`.

| Field | Type | Req. | Meaning / rule | Set by |
|---|---|---|---|---|
| `specversion` | string | yes | `"1.0"` | CRM |
| `id` | UUID | yes | **The canonical eventId.** Unique per business event, stable across producer retries, and the dedup key. It is **not repeated inside `data`**: there is exactly one event identifier. | CRM |
| `source` | URI | yes | Producing system, e.g. `crm://contact-service`. Checked against an allowlist. | CRM |
| `type` | string | yes | `com.crm.contact.requested`. The major version is in the topic name and the schema. | CRM |
| `subject` | string | yes | customerId (must equal `data.customerId`, otherwise `SCHEMA_INVALID`) | CRM |
| `time` | RFC 3339 | yes | Business event time | CRM |
| `datacontenttype` | string | yes | `application/json` | CRM |
| `dataschema` | URI | yes | Registry URI with minor version, e.g. `.../contact-requested/versions/1.2` | CRM |
| `tenantid` | string | yes | Provider tenant; selects the consumer group, rate bucket and credentials | CRM |
| `correlationid` | UUID | yes | Business correlation carried through to the result | CRM |
| `traceparent` | W3C | yes | Distributed trace context | CRM |
| `customersequence` | int64 | preferred | Monotonic per customer. Used for regression and gap detection (A1). | CRM |
| `templateversion` | string | no | Pins the template version; otherwise the active version is resolved (A8) | CRM |
| `data.customerId` | string | yes | Customer identifier; the ordering key | CRM |
| `data.templateId` | string | yes | Provider template identifier | CRM |
| `data.parameters` | map<string,string> | yes | Template placeholders. May contain PII, so never logged. | CRM |
| `data.channel` | enum | yes | `SMS`, `EMAIL`, `PUSH` or `WHATSAPP` | CRM |
| `data.consent.status` | enum | yes | `GRANTED`, `DENIED`, `WITHDRAWN` or `UNKNOWN`. Only `GRANTED` is sent. | CRM |
| `data.consent.capturedAt` | RFC 3339 | yes | When consent was captured | CRM |

JSON Schema excerpt (`data`), registered in Glue Schema Registry with **BACKWARD** compatibility:

```
{ "type": "object", "additionalProperties": false,
  "required": ["customerId","templateId","parameters","channel","consent"],
  "properties": {
    "customerId": { "type": "string", "minLength": 1, "maxLength": 64 },
    "templateId": { "type": "string", "pattern": "^[A-Za-z0-9_.-]{1,64}$" },
    "parameters": { "type": "object", "additionalProperties": { "type": "string", "maxLength": 1024 }, "maxProperties": 50 },
    "channel":    { "enum": ["SMS","EMAIL","PUSH","WHATSAPP"] },
    "consent":    { "type": "object", "required": ["status","capturedAt"],
                    "properties": { "status": { "enum": ["GRANTED","DENIED","WITHDRAWN","UNKNOWN"] },
                                    "capturedAt": { "type": "string", "format": "date-time" } } } } }
```

The maximum message size is 64 KB (`PAYLOAD_TOO_LARGE` above that).

## 4.2 Sample input events

**E1, C123:** valid, delivered.

```json
{
  "specversion": "1.0",
  "id": "0193f1a0-0001-7000-8000-000000000e01",
  "source": "crm://contact-service",
  "type": "com.crm.contact.requested",
  "subject": "C123",
  "time": "2026-12-08T10:15:00.000Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/contact-requested/versions/1.2",
  "tenantid": "tenant-retail-uk",
  "correlationid": "0193f1a0-0001-7000-8000-0000000c0001",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "customersequence": 41,
  "data": {
    "customerId": "C123",
    "templateId": "appt_reminder",
    "parameters": { "firstName": "Asha", "appointmentDate": "2026-12-12", "clinic": "Leeds Central" },
    "channel": "SMS",
    "consent": { "status": "GRANTED", "capturedAt": "2026-11-02T09:00:00Z" }
  }
}
```

**E2, C123:** a template placeholder is missing (`appointmentDate`), so validation fails with `TEMPLATE_PARAM_MISSING`.

```json
{
  "specversion": "1.0",
  "id": "0193f1a0-0001-7000-8000-000000000e02",
  "source": "crm://contact-service",
  "type": "com.crm.contact.requested",
  "subject": "C123",
  "time": "2026-12-08T10:15:02.000Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/contact-requested/versions/1.2",
  "tenantid": "tenant-retail-uk",
  "correlationid": "0193f1a0-0001-7000-8000-0000000c0002",
  "traceparent": "00-7a1c2e9f0b3d4c5e8f6a7b8c9d0e1f20-1a2b3c4d5e6f7081-01",
  "customersequence": 42,
  "data": {
    "customerId": "C123",
    "templateId": "appt_reminder",
    "parameters": { "firstName": "Asha", "clinic": "Leeds Central" },
    "channel": "SMS",
    "consent": { "status": "GRANTED", "capturedAt": "2026-11-02T09:00:00Z" }
  }
}
```

**E3, C123:** valid, but held behind E2.

```json
{
  "specversion": "1.0",
  "id": "0193f1a0-0001-7000-8000-000000000e03",
  "source": "crm://contact-service",
  "type": "com.crm.contact.requested",
  "subject": "C123",
  "time": "2026-12-08T10:15:05.000Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/contact-requested/versions/1.2",
  "tenantid": "tenant-retail-uk",
  "correlationid": "0193f1a0-0001-7000-8000-0000000c0003",
  "traceparent": "00-2c3d4e5f60718293a4b5c6d7e8f90a1b-2b3c4d5e6f708192-01",
  "customersequence": 43,
  "data": {
    "customerId": "C123",
    "templateId": "appt_confirmation",
    "parameters": { "firstName": "Asha", "appointmentDate": "2026-12-12" },
    "channel": "SMS",
    "consent": { "status": "GRANTED", "capturedAt": "2026-11-02T09:00:00Z" }
  }
}
```

**E4, C987:** another customer whose consent was withdrawn. This is a valid business outcome, not a poison event.

```json
{
  "specversion": "1.0",
  "id": "0193f1a0-0001-7000-8000-000000000e04",
  "source": "crm://contact-service",
  "type": "com.crm.contact.requested",
  "subject": "C987",
  "time": "2026-12-08T10:15:06.000Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/contact-requested/versions/1.2",
  "tenantid": "tenant-retail-uk",
  "correlationid": "0193f1a0-0001-7000-8000-0000000c0004",
  "traceparent": "00-3d4e5f60718293a4b5c6d7e8f90a1b2c-3c4d5e6f70819203-01",
  "customersequence": 7,
  "data": {
    "customerId": "C987",
    "templateId": "promo_winter",
    "parameters": { "firstName": "Ravi" },
    "channel": "EMAIL",
    "consent": { "status": "WITHDRAWN", "capturedAt": "2026-12-01T18:30:00Z" }
  }
}
```

**E5, C456:** an unrelated customer, possibly in the **same partition 17** as C123. It is consumed after E3 and delivered while C123 is parked, which shows independent processing.

```json
{
  "specversion": "1.0",
  "id": "0193f1a0-0001-7000-8000-000000000e05",
  "source": "crm://contact-service",
  "type": "com.crm.contact.requested",
  "subject": "C456",
  "time": "2026-12-08T10:15:05.500Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/contact-requested/versions/1.2",
  "tenantid": "tenant-retail-uk",
  "correlationid": "0193f1a0-0001-7000-8000-0000000c0005",
  "traceparent": "00-5e6f708192a3b4c5d6e7f8091a2b3c4d-4d5e6f7081920314-01",
  "customersequence": 12,
  "data": {
    "customerId": "C456",
    "templateId": "appt_reminder",
    "parameters": { "firstName": "Meera", "appointmentDate": "2026-12-14", "clinic": "York North" },
    "channel": "SMS",
    "consent": { "status": "GRANTED", "capturedAt": "2026-10-20T08:00:00Z" }
  }
}
```

## 4.3 Delivery-result event: `com.adapter.contact.delivery-result` v1

Topic: `contact.delivery-results.v1`. Kafka key: `customerId`, so results for a customer are ordered. Results are published only through the transactional **outbox**. **One result is written per ledger transition into a reportable status.**

| Field | Type | Meaning |
|---|---|---|
| `id` | UUID | **The resultId, canonical** (not repeated in `data`): `UUIDv5(namespace, eventId + ":" + transitionSeq)`. Deterministic, so a republished duplicate has the same ID. |
| `data.eventId` | UUID | The input event's CloudEvents `id` (a reference, not a second identifier) |
| `data.transitionSeq` | int | The ledger `version` after this transition: RECEIVED = 1, then +1 per transition, so a DELIVERED result is at least 3. Increases for each event; gaps are normal, because `RECEIVED` and `IN_FLIGHT` produce no result. **Consumers keep the highest `transitionSeq` per `eventId`.** |
| `data.customerId`, `data.tenantId`, `data.correlationId` | string / UUID | Copied from the input |
| `data.status` | enum | `DELIVERED`, `SUPPRESSED_NO_CONSENT`, `REJECTED`, `PARKED` or `SKIPPED` |
| `data.terminal` | bool | Fixed by status (table 4.5) |
| `data.parked` | bool | Whether the customer is parked when this result is written |
| `data.park` | object or null | When parked: `{ blockingEventId, parkedAt, heldCount, state }`. `state` is `PARKED`, `RELEASE_REQUESTED` or `DRAINING`. |
| `data.blockedByEventId` | UUID or null | For `PARKED`, the event blocking the customer |
| `data.reason` | object or null | `{ code, category: VALIDATION, CONSENT, PROVIDER_PERMANENT, RETRY_EXHAUSTED, SEQUENCE, ORDERING or OPERATOR, retryable, detail }`. `detail` never contains PII. |
| `data.templateVersion` | string or null | The resolved template version (A8) |
| `data.provider` | object or null | `{ messageId, httpStatus }` |
| `data.attempts` | int | Number of provider attempts counted (429s excluded) |
| `data.firstAttemptAt`, `data.completedAt` | RFC 3339 or null | Timing |
| `data.source` | object | `{ topic, partition, offset }` of the input event |
| `data.replayId` | UUID | Present **only** on a result written by an approved REDELIVER (omitted otherwise), so a redelivery is never mistaken for the original delivery |
| `data.adapterVersion` | string | Adapter build |

## 4.4 Sample delivery results

**E1 → `DELIVERED`** (terminal):

```json
{
  "specversion": "1.0",
  "id": "5d0c7b3e-2f1a-5c4b-9e8d-7a6b5c4d3e01",
  "source": "adapter://contact-event-adapter/tenant-retail-uk",
  "type": "com.adapter.contact.delivery-result",
  "subject": "C123",
  "time": "2026-12-08T10:15:00.640Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/delivery-result/versions/1.0",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-5e6f708192a3b4c5-01",
  "data": {
    "eventId": "0193f1a0-0001-7000-8000-000000000e01",
    "transitionSeq": 3,
    "customerId": "C123",
    "tenantId": "tenant-retail-uk",
    "correlationId": "0193f1a0-0001-7000-8000-0000000c0001",
    "status": "DELIVERED",
    "terminal": true,
    "parked": false,
    "park": null,
    "blockedByEventId": null,
    "reason": null,
    "templateVersion": "appt_reminder@7",
    "provider": { "messageId": "msg_8f2d91c4", "httpStatus": 202 },
    "attempts": 1,
    "firstAttemptAt": "2026-12-08T10:15:00.410Z",
    "completedAt": "2026-12-08T10:15:00.630Z",
    "source": { "topic": "crm.contact-events.v1", "partition": 17, "offset": 2001 },
    "adapterVersion": "1.4.0"
  }
}
```

**E2 → `REJECTED`** (non-terminal: C123 is parked and awaiting correction):

```json
{
  "specversion": "1.0",
  "id": "8a1e4f6b-3c2d-5e7f-a081-92b3c4d5e602",
  "source": "adapter://contact-event-adapter/tenant-retail-uk",
  "type": "com.adapter.contact.delivery-result",
  "subject": "C123",
  "time": "2026-12-08T10:15:02.050Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/delivery-result/versions/1.0",
  "traceparent": "00-7a1c2e9f0b3d4c5e8f6a7b8c9d0e1f20-6f708192a3b4c5d6-01",
  "data": {
    "eventId": "0193f1a0-0001-7000-8000-000000000e02",
    "transitionSeq": 2,
    "customerId": "C123",
    "tenantId": "tenant-retail-uk",
    "correlationId": "0193f1a0-0001-7000-8000-0000000c0002",
    "status": "REJECTED",
    "terminal": false,
    "parked": true,
    "park": { "blockingEventId": "0193f1a0-0001-7000-8000-000000000e02", "parkedAt": "2026-12-08T10:15:02.040Z", "heldCount": 1, "state": "PARKED" },
    "blockedByEventId": null,
    "reason": {
      "code": "TEMPLATE_PARAM_MISSING",
      "category": "VALIDATION",
      "retryable": false,
      "detail": "template appt_reminder@7 requires placeholder 'appointmentDate'"
    },
    "templateVersion": "appt_reminder@7",
    "provider": null,
    "attempts": 0,
    "firstAttemptAt": null,
    "completedAt": null,
    "source": { "topic": "crm.contact-events.v1", "partition": 17, "offset": 2002 },
    "adapterVersion": "1.4.0"
  }
}
```

**E3 → `PARKED`** (non-terminal: held behind E2):

```json
{
  "specversion": "1.0",
  "id": "c3d4e5f6-0718-5293-a4b5-c6d7e8f90a03",
  "source": "adapter://contact-event-adapter/tenant-retail-uk",
  "type": "com.adapter.contact.delivery-result",
  "subject": "C123",
  "time": "2026-12-08T10:15:05.030Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/delivery-result/versions/1.0",
  "traceparent": "00-2c3d4e5f60718293a4b5c6d7e8f90a1b-708192a3b4c5d6e7-01",
  "data": {
    "eventId": "0193f1a0-0001-7000-8000-000000000e03",
    "transitionSeq": 2,
    "customerId": "C123",
    "tenantId": "tenant-retail-uk",
    "correlationId": "0193f1a0-0001-7000-8000-0000000c0003",
    "status": "PARKED",
    "terminal": false,
    "parked": true,
    "park": { "blockingEventId": "0193f1a0-0001-7000-8000-000000000e02", "parkedAt": "2026-12-08T10:15:02.040Z", "heldCount": 2, "state": "PARKED" },
    "blockedByEventId": "0193f1a0-0001-7000-8000-000000000e02",
    "reason": {
      "code": "HELD_BEHIND_BLOCKER",
      "category": "ORDERING",
      "retryable": true,
      "detail": "held behind blocking event 0193f1a0-0001-7000-8000-000000000e02"
    },
    "templateVersion": null,
    "provider": null,
    "attempts": 0,
    "firstAttemptAt": null,
    "completedAt": null,
    "source": { "topic": "crm.contact-events.v1", "partition": 17, "offset": 2003 },
    "adapterVersion": "1.4.0"
  }
}
```

**E4 → `SUPPRESSED_NO_CONSENT`** (terminal: the provider is never called, and C987 is not parked):

```json
{
  "specversion": "1.0",
  "id": "d4e5f607-1829-53a4-b5c6-d7e8f90a1b04",
  "source": "adapter://contact-event-adapter/tenant-retail-uk",
  "type": "com.adapter.contact.delivery-result",
  "subject": "C987",
  "time": "2026-12-08T10:15:06.020Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/delivery-result/versions/1.0",
  "traceparent": "00-3d4e5f60718293a4b5c6d7e8f90a1b2c-8192a3b4c5d6e7f8-01",
  "data": {
    "eventId": "0193f1a0-0001-7000-8000-000000000e04",
    "transitionSeq": 2,
    "customerId": "C987",
    "tenantId": "tenant-retail-uk",
    "correlationId": "0193f1a0-0001-7000-8000-0000000c0004",
    "status": "SUPPRESSED_NO_CONSENT",
    "terminal": true,
    "parked": false,
    "park": null,
    "blockedByEventId": null,
    "reason": { "code": "CONSENT_NOT_GRANTED", "category": "CONSENT", "retryable": false, "detail": "consent WITHDRAWN for channel EMAIL" },
    "templateVersion": "promo_winter@3",
    "provider": null,
    "attempts": 0,
    "firstAttemptAt": null,
    "completedAt": "2026-12-08T10:15:06.010Z",
    "source": { "topic": "crm.contact-events.v1", "partition": 4, "offset": 88310 },
    "adapterVersion": "1.4.0"
  }
}
```

**E5 (C456) → `DELIVERED`** (terminal), delivered while C123 is still parked: same partition, different lane.

```json
{
  "specversion": "1.0",
  "id": "e5f60718-293a-54b5-c6d7-e8f90a1b2c05",
  "source": "adapter://contact-event-adapter/tenant-retail-uk",
  "type": "com.adapter.contact.delivery-result",
  "subject": "C456",
  "time": "2026-12-08T10:15:05.910Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/delivery-result/versions/1.0",
  "traceparent": "00-5e6f708192a3b4c5d6e7f8091a2b3c4d-a3b4c5d6e7f80912-01",
  "data": {
    "eventId": "0193f1a0-0001-7000-8000-000000000e05",
    "transitionSeq": 3,
    "customerId": "C456",
    "tenantId": "tenant-retail-uk",
    "correlationId": "0193f1a0-0001-7000-8000-0000000c0005",
    "status": "DELIVERED",
    "terminal": true,
    "parked": false,
    "park": null,
    "blockedByEventId": null,
    "reason": null,
    "templateVersion": "appt_reminder@7",
    "provider": { "messageId": "msg_4b9e07d2", "httpStatus": 202 },
    "attempts": 1,
    "firstAttemptAt": "2026-12-08T10:15:05.700Z",
    "completedAt": "2026-12-08T10:15:05.900Z",
    "source": { "topic": "crm.contact-events.v1", "partition": 17, "offset": 2004 },
    "adapterVersion": "1.4.0"
  }
}
```

**E2 after operator RETRY (template fixed) → `DELIVERED`.** This is a higher `transitionSeq` with a different `resultId`, which shows that `REJECTED` was non-terminal:

```json
{
  "specversion": "1.0",
  "id": "9b2f5a7c-4d3e-5f80-b192-a3c4d5e6f704",
  "source": "adapter://contact-event-adapter/tenant-retail-uk",
  "type": "com.adapter.contact.delivery-result",
  "subject": "C123",
  "time": "2026-12-08T10:41:12.300Z",
  "datacontenttype": "application/json",
  "dataschema": "glue://contact-schemas/delivery-result/versions/1.0",
  "traceparent": "00-7a1c2e9f0b3d4c5e8f6a7b8c9d0e1f20-92a3b4c5d6e7f809-01",
  "data": {
    "eventId": "0193f1a0-0001-7000-8000-000000000e02",
    "transitionSeq": 4,
    "customerId": "C123",
    "tenantId": "tenant-retail-uk",
    "correlationId": "0193f1a0-0001-7000-8000-0000000c0002",
    "status": "DELIVERED",
    "terminal": true,
    "parked": true,
    "park": { "blockingEventId": "0193f1a0-0001-7000-8000-000000000e02", "parkedAt": "2026-12-08T10:15:02.040Z", "heldCount": 1, "state": "DRAINING" },
    "blockedByEventId": null,
    "reason": null,
    "templateVersion": "appt_reminder@8",
    "provider": { "messageId": "msg_c71a03e9", "httpStatus": 202 },
    "attempts": 1,
    "firstAttemptAt": "2026-12-08T10:41:12.050Z",
    "completedAt": "2026-12-08T10:41:12.290Z",
    "source": { "topic": "crm.contact-events.v1", "partition": 17, "offset": 2002 },
    "adapterVersion": "1.4.0"
  }
}
```

C123 is still parked (`DRAINING`, E3 still held) when this result is written. E3 then follows with `DELIVERED` at `transitionSeq` 4, and C123 is unparked in that same transaction.

## 4.5 Status and error semantics

**Status (binding):**

| Status | Terminal? | Meaning | Can be followed by |
|---|---|---|---|
| `DELIVERED` | Yes | The provider accepted the request (2xx, A6) | nothing, except a further `DELIVERED` carrying `data.replayId` from an approved REDELIVER |
| `SUPPRESSED_NO_CONSENT` | Yes | Consent was not GRANTED, so the provider wasn't called | nothing |
| `SKIPPED` | Yes | An operator skipped the event, with an approver | nothing |
| `REJECTED` | No | Permanent failure (known-final: the provider did not accept it); the customer is parked and **awaiting correction** | `DELIVERED`, `SUPPRESSED_NO_CONSENT`, `SKIPPED`, or `REJECTED` again (a RETRY can fail again, with a new transitionSeq) |
| `PARKED` | No | Either the **blocking** event after retries were exhausted (`RETRY_EXHAUSTED`), or **held** behind `blockedByEventId` (`HELD_BEHIND_BLOCKER`), or spilled behind an in-lane retry (`RETRY_IN_PROGRESS`), or held for a replay (`REPLAY_IN_PROGRESS`) | `DELIVERED`, `SUPPRESSED_NO_CONSENT`, `REJECTED`, `SKIPPED` |

Every event ends in exactly one terminal status. Internal ledger states that are never published: `RECEIVED`, `IN_FLIGHT`.

**REDELIVER never changes an event's terminal status.** The ledger row stays `DELIVERED`; the redelivery's in-flight state is tracked on its `parked_event` row. A successful redelivery increments the ledger `version` and writes one more `DELIVERED` result with `data.replayId`. A failed one writes no result: it is recorded in `operator_audit` and the replay report, and the drain continues.

**Error and reason codes (16 codes):**

| Code | Category | Retryable? | Action |
|---|---|---|---|
| `SCHEMA_INVALID` | VALIDATION | no | `REJECTED`, park customer, DLQ copy |
| `UNSUPPORTED_VERSION` | VALIDATION | no | `REJECTED`, park (an unknown major version) |
| `TEMPLATE_UNKNOWN` | VALIDATION | after a fix | One catalog refresh first, then `REJECTED` and park |
| `TEMPLATE_CHANNEL_MISMATCH` | VALIDATION | no | `REJECTED`, park |
| `TEMPLATE_PARAM_MISSING` | VALIDATION | no | `REJECTED`, park |
| `PAYLOAD_TOO_LARGE` | VALIDATION | no | `REJECTED`, park |
| `CONSENT_NOT_GRANTED` | CONSENT | no | `SUPPRESSED_NO_CONSENT`, **not** parked |
| `PROVIDER_REJECTED_4XX` | PROVIDER_PERMANENT | no | Provider 400/404/422, a business-conflict 409, or an **unrecognised** 409: `REJECTED`, park |
| `RETRY_EXHAUSTED` | RETRY_EXHAUSTED | yes (auto) | `PARKED` after 8 attempts or 10 min (429 and open-circuit time excluded). Auto-retried every 5 min with the **same** `Idempotency-Key` (the outcome is unknown) until **`firstAttemptAt + 24 h`**: the provider's key retention (P1) runs from the first send, not from parking. After that it becomes operator-only, because a resend after the key has expired could duplicate (see RETRY below). |
| `IDEMPOTENCY_CONFLICT` | PROVIDER_PERMANENT | no | Provider `409 IDEMPOTENCY_KEY_REUSED` (same key, different payload): `REJECTED`, park, **page**. This is an adapter defect, because changed payloads always use `eventId:releaseId`. |
| `HELD_BEHIND_BLOCKER` | ORDERING | yes (on release) | `PARKED`: a valid event held behind `blockedByEventId`. **Not** counted in `validation_failures_total`. |
| `SEQUENCE_REGRESSION` | SEQUENCE | after a fix | Unknown event with `customersequence ≤ last_accepted_seq`: `REJECTED`, park |
| `DUPLICATE_CONFLICT` | INTEGRITY | no | Same `eventId` with a different payload hash. **No ledger change and no result** (the original's status stands, so consumers can't see it overwritten); the customer is **not** parked. DLQ copy of the conflicting record, page, offset done. Not counted in `validation_failures_total`. |
| `RETRY_IN_PROGRESS` | ORDERING | yes (auto) | `PARKED`: a hot customer exceeded 100 buffered events behind an in-lane retry and was spilled to the parked store, so it can't fill the partition buffer. Released automatically when the retry finishes. |
| `REPLAY_IN_PROGRESS` | OPERATOR | yes (on completion) | `PARKED`: the customer is parked by its owner for an approved REDELIVER; live events are held until the replay drain finishes. |
| `SKIPPED_BY_OPERATOR` | OPERATOR | n/a | `SKIPPED` (terminal), audited, with an approver |

## 4.6 Versioning rules

- **Major version** (breaking change): new `type` major and new topic (`crm.contact-events.v2`). The adapter consumes N and N−1 in parallel during a migration. An unknown major version is `UNSUPPORTED_VERSION`.
- **Minor version** (additive and optional only): a new `dataschema` minor version under **BACKWARD** compatibility in Glue Schema Registry. Unknown optional fields are ignored.
- **Result event:** versioned the same way (`contact.delivery-results.v1`, `dataschema .../delivery-result/versions/1.x`).
- **`adapterVersion`** goes on every result, for forensic correlation.

## 4.7 Kafka topics, keys and headers

| Topic | Key | Headers | Retention | Producer / consumer |
|---|---|---|---|---|
| `crm.contact-events.v1` (48 partitions) | customerId | `ce_id`, `ce_type`, `traceparent` | ≥ 7 days (A5) | CRM / `contact-adapter.<tenantId>` |
| `contact.delivery-results.v1` | customerId | `ce_id` (= resultId), `ce_type`, `traceparent` | 7 days | Outbox publisher / CRM and downstream |
| `contact.events.dlq.v1` | customerId | `x-error-code`, `x-error-category`, `x-error-detail`, `x-source-topic`, `x-source-partition`, `x-source-offset`, `x-adapter-version`, `traceparent` | 30 days, restricted ACL | Outbox publisher / operators (audit only) |

## 4.8 Provider request excerpt

Illustrative only; the provider's real contract is not redesigned.

```
POST https://api.provider.example/v1/messages
Authorization: Bearer <OAuth2 client-credentials token for tenant-retail-uk>
Idempotency-Key: 0193f1a0-0001-7000-8000-000000000e01        (see key rules below)
traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
Content-Type: application/json

{ "externalRef": "C123", "channel": "SMS", "template": { "id": "appt_reminder", "version": "7" },
  "parameters": { "firstName": "Asha", "appointmentDate": "2026-12-12", "clinic": "Leeds Central" },
  "sequence": 12 }        // = dispatchSeq for C123 (the adapter's own counter, independent of customersequence 41); sent only if the provider supports ordering tokens (A3, P4)

202 Accepted  { "messageId": "msg_8f2d91c4" }
429 Too Many Requests  Retry-After: 2
```

**Provider response classification:** the 409 codes are assumed provider semantics (A3).

| Response | Class | Action | Counts as an attempt? |
|---|---|---|---|
| 2xx | success | `DELIVERED` (ledger + outbox in one transaction) | n/a |
| 429 | throttling | Honour `Retry-After`, AIMD halves the rate | **no** |
| 5xx, timeout, connection error | transient | In-lane back-off 1 s up to 60 s, full jitter, for 8 attempts or 10 min, then `RETRY_EXHAUSTED` | yes |
| 409 `IDEMPOTENCY_IN_PROGRESS` (same key, original still executing) | in progress | **Not a failure.** Re-poll with the same key (1 s up to 10 s). The customer's next event waits. After 10 min, `RETRY_EXHAUSTED` with the same key kept. | **no** |
| 409 `IDEMPOTENCY_KEY_REUSED` (same key, different payload) | permanent defect | `REJECTED / IDEMPOTENCY_CONFLICT`, park, page | n/a |
| 409 business conflict, or an unrecognised 409 | permanent | `REJECTED / PROVIDER_REJECTED_4XX`, park. A 409 is never blindly retried. | n/a |
| 400 / 404 / 422 | permanent | `REJECTED / PROVIDER_REJECTED_4XX`, park | n/a |

**Idempotency-Key rules:**

| Situation | Key | Why |
|---|---|---|
| First send, transient retries, `IN_FLIGHT` reconcile, `RETRY_EXHAUSTED` auto-retry (≤ 24 h) | `eventId` | The outcome is unknown, so the provider must dedup |
| Operator RETRY or REPLACE when the prior outcome is **known-final**: never reached the provider (validation), or the provider returned a final 4xx | `eventId:releaseId` | Reusing `eventId` would return the cached 4xx, or fail on a body mismatch, so the customer could never be released |
| Replay `redeliver` | `eventId:replayId` | A deliberate resend, approved |

## 4.9 Operator API excerpt

Authentication is SSO with OIDC. Roles are `adapter-viewer`, `adapter-operator` and `adapter-approver`, and they are **tenant-scoped**: the token carries a `tenants` claim, and every call is authorised against the `{tenantId}` in its path. An operator for tenant A can't see or act on tenant B. Every mutating call writes to `operator_audit`.

```
GET  /v1/tenants/{tenantId}/parked?reason=&templateId=&olderThan=           adapter-viewer
GET  /v1/tenants/{tenantId}/parked/{customerId}                             adapter-viewer (payloads redacted)
POST /v1/tenants/{tenantId}/parked/{customerId}/retry   {reason}            adapter-operator
POST /v1/tenants/{tenantId}/parked/{customerId}/replace {eventId, correctedPayload, reason}
                                                                           adapter-operator + adapter-approver
POST /v1/tenants/{tenantId}/parked/{customerId}/skip    {eventId, reason}   adapter-operator + adapter-approver
POST /v1/tenants/{tenantId}/parked:retry {reasonCode, templateId, parkedBefore, dryRun, reason}
                                                                           bulk RETRY after a mass poisoning (e.g. a bad template deploy):
                                                                           adapter-operator + adapter-approver, dry run returns counts,
                                                                           one audit row per customer, owners still drain each customer in order
POST /v1/tenants/{tenantId}/replays {mode: results-only|redeliver, from, to, filter, dryRun, reason}
                                                                           redeliver: adapter-operator + adapter-approver
Headers: If-Match: <parked_customer.version>
```

Errors: `403 TENANT_NOT_AUTHORISED`, `404 CUSTOMER_NOT_PARKED`, `409 RELEASE_IN_PROGRESS`, `409 OUTCOME_UNKNOWN`, `409 KEY_WINDOW_EXPIRED`, `412 VERSION_MISMATCH`, `422 CORRECTED_PAYLOAD_INVALID`, `403 APPROVAL_REQUIRED`.

**Unknown outcomes.** A `RETRY_EXHAUSTED` blocker may already have been accepted by the provider. While `now < firstAttemptAt + 24 h`, REPLACE and SKIP return `409 OUTCOME_UNKNOWN`: the operator must RETRY first, which returns the original outcome (P1). After that window, RETRY, REPLACE and SKIP return `409 KEY_WINDOW_EXPIRED` unless the request carries `acknowledgeUnknownOutcome: true` with an approver; the stated risk (a possible duplicate, or SKIPPED for a message that was in fact sent) is written to `operator_audit`.

**Replay requests.** `POST .../replays` only writes `replay_request` rows. The replay job never parks a customer or calls the provider. Each partition owner polls `replay_request` and `parked_customer` for its partitions every 1 s and does the epoch-fenced park (`REPLAY_IN_PROGRESS`), the inserts into `parked_event` and the drain itself, so live and replayed events can't interleave.

**Replay and release semantics** (the operations are distinct, and none can reorder a customer or duplicate silently):

| Operation | Applies to | Provider call / Idempotency-Key | Duplicate risk | Ordering |
|---|---|---|---|---|
| **RETRY** | the blocking event of a parked customer, original payload | `eventId` if the outcome is unknown (`RETRY_EXHAUSTED`) and `now < firstAttemptAt + 24 h`; `eventId:releaseId` if it was known-final (validation or 4xx), or after the window with `acknowledgeUnknownOutcome` | none within the window (deduped by P1) or when known-final (never accepted). After the window: a **possible duplicate**, approved and audited, never silent. | owner-only drain, first in the held queue |
| **REPLACE** | the blocking event, with a corrected payload (approver; the original is kept in `operator_audit`) | `eventId:releaseId`; the eventId identity is kept | none: allowed only when the original is known-final (never accepted); otherwise `409 OUTCOME_UNKNOWN`, or after the window an acknowledged, audited possible duplicate | takes the original's position |
| **SKIP** | the blocking event (approver) | **no call**; becomes `SKIPPED` (terminal) | none when known-final; with an unknown outcome, `409 OUTCOME_UNKNOWN` until the window ends, then only with `acknowledgeUnknownOutcome` (audited) | the drain continues with the next held event |
| **REDELIVER** | an event that already **completed** (approver plus a mandatory dry run) | `eventId:replayId` | **an intentional, approved, audited duplicate.** The provider sends it again; the ledger stays `DELIVERED` and the new result carries `data.replayId`. | the customer is parked for the replay, and events are re-sent in their original relative order with nothing interleaved. It doesn't claim to restore historical order relative to later events already delivered. |
| **results-only** | any event | **no call**; re-emits the current result with the same `id` | none | n/a |

## 4.10 Data models (Aurora PostgreSQL, pseudo-DDL)

```
delivery_ledger (
  event_id uuid PK, tenant_id text, customer_id text, payload_sha256 bytea, template_version text,
  dispatch_seq bigint,                                             -- per-customer dispatch order, sent as provider sequence (P4)
  status text CHECK (status IN ('RECEIVED','IN_FLIGHT','DELIVERED','SUPPRESSED_NO_CONSENT','REJECTED','PARKED','SKIPPED')),
  attempts int, provider_message_id text, last_error_code text,
  kafka_partition int, kafka_offset bigint, version int,           -- version = transitionSeq
  created_at timestamptz, updated_at timestamptz )                 -- retained 30 days after a terminal status; rows of parked events are exempt until released

customer_state ( tenant_id text, customer_id text, last_accepted_seq bigint, next_dispatch_seq bigint, PK (tenant_id, customer_id) )

parked_customer (
  tenant_id text, customer_id text, kafka_partition int, blocking_event_id uuid, reason_code text,
  state text CHECK (state IN ('PARKED','RELEASE_REQUESTED','DRAINING')),
  held_count int, parked_at timestamptz, version int, PK (tenant_id, customer_id) )

parked_event (
  event_id uuid PK, tenant_id text, customer_id text, kafka_offset bigint,
  payload bytea,                                                   -- KMS envelope-encrypted
  status text, held_at timestamptz,
  INDEX (tenant_id, customer_id, kafka_offset) )                   -- drain order

partition_lease (
  tenant_id text, kafka_partition int, epoch bigint, owner text NULL, heartbeat_at timestamptz,
  PK (tenant_id, kafka_partition) )
  -- every transition: ... WHERE EXISTS (SELECT 1 FROM partition_lease WHERE ... AND epoch = :myEpoch)

outbox (
  outbox_id bigserial PK, tenant_id text, kafka_partition int,
  topic text CHECK (topic IN ('contact.delivery-results.v1','contact.events.dlq.v1')),
  message_key text, headers jsonb, payload jsonb,
  result_id uuid NULL, created_at timestamptz, published_at timestamptz NULL,
  INDEX (tenant_id, kafka_partition, outbox_id) WHERE published_at IS NULL )   -- published rows batch-deleted within 15 min

replay_request (                                                   -- written by the replay job, consumed only by the partition owner
  replay_id uuid, tenant_id text, customer_id text, kafka_partition int, event_ids uuid[],
  state text CHECK (state IN ('REQUESTED','PARKED','DRAINING','DONE')), requested_by text, approver text,
  created_at timestamptz, PK (replay_id, tenant_id, customer_id) )

operator_audit (                                                   -- append-only: INSERT grant only
  audit_id bigserial PK, at timestamptz, actor text, approver text NULL, action text,
  tenant_id text, customer_id text, event_id uuid NULL, replay_id uuid NULL,
  reason text, before jsonb, after jsonb, trace_id text )
```

**Outbox capacity.** Kafka publication can fail independently of provider delivery, so the outbox is explicitly bounded:

| Item | Value |
|---|---|
| Growth | 1 row per processed event (result), **2 rows per rejected event** (result + DLQ copy). Rows that need no provider call (validation failures, held `PARKED`, `SUPPRESSED_NO_CONSENT`) are not limited by the 90 rps token bucket; they arrive at read speed. Worst case, a mass validation failure (e.g. a bad template deploy) at the 1,000/s peak gives about **2,000 rows/s**, or about 6,000 rows/s during a 3,000/s burst. About 2 KB per row. |
| Unpublished cap | **250,000 rows per tenant** (about 500 MB); ≤ about 5 GB for 10 tenants, sized into Aurora storage. Rows accumulate only while Kafka publication is failing. Time to the 80% back-pressure point (200,000 rows): about 37 min at 90 rows/s (normal delivery), about 100 s at 2,000 rows/s, about 33 s at 6,000 rows/s. The **80% back-pressure, not the growth rate, is what bounds the outbox.** |
| Maximum unpublished age | target < 5 s. Warn at oldest > 60 s; page at > 300 s or at ≥ 50% of the cap |
| Back-pressure | at **80% of the cap**, the tenant group stops taking new events (pauses partitions, stops dispatching), so no new rows are created. In-flight lanes finish and record their outcome. Resumes below 60%. The backlog stays in Kafka. |
| Never discarded | unpublished rows are never deleted. The ledger remains the system of record, and `results-only` replay can re-emit any result. |
| Cleanup | published rows are batch-deleted (≤ 10,000 per batch) **within 15 min of publication**, so the published set is ≤ about 81,000 rows per tenant |

**Transaction patterns (pseudocode):**

```
-- outcome after a provider 2xx
BEGIN;
  UPDATE delivery_ledger SET status='DELIVERED', version=version+1, provider_message_id=:mid
   WHERE event_id=:eid AND version=:v AND status='IN_FLIGHT' AND lease_ok(:tenant,:partition,:epoch);
  INSERT INTO outbox(topic, message_key, payload, result_id, ...) VALUES ('contact.delivery-results.v1', :customerId, :result, uuid_v5(:ns, :eid||':'||(:v+1)), ...);
COMMIT;     -- 0 rows updated means fenced or stale, so roll back and drop local state for the partition

-- park on a permanent failure (E2): RECEIVED (v1) and REJECTED (v2) in one transaction
BEGIN;
  INSERT INTO delivery_ledger(event_id, ..., status, version) SELECT :eid, ..., 'REJECTED', 2 WHERE lease_ok(...);   -- v1 RECEIVED is implicit
  -- (an event already at RECEIVED from an earlier attempt is UPDATEd: status='REJECTED', version=version+1)
  INSERT INTO parked_customer(...) VALUES (:tenant, :customerId, :partition, :eid, :code, 'PARKED', 1, now(), 1);
  INSERT INTO parked_event(...)    VALUES (:eid, ..., :offset, kms_encrypt(:payload), 'BLOCKING', now());
  INSERT INTO outbox ... REJECTED result;  INSERT INTO outbox ... DLQ copy;
COMMIT;

-- hold a later event of a parked customer (E3)
BEGIN;
  INSERT INTO delivery_ledger(event_id, ..., status, version) SELECT :eid, ..., 'PARKED', 2 WHERE lease_ok(...);    -- RECEIVED (v1) to PARKED (v2); needed for dedup and the drain
  INSERT INTO parked_event(...) VALUES (:eid, ..., :offset, kms_encrypt(:payload), 'HELD', now());
  UPDATE parked_customer SET held_count = held_count + 1 WHERE ...;
  INSERT INTO outbox ... PARKED result (blockedByEventId = blocking event);
COMMIT;
```
