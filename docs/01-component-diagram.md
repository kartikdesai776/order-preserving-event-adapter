# 1. Component Diagram: Contact Event Adapter

**Scope:** the adapter and its immediate dependencies only. The CRM and the external messaging provider are **Out of scope** boundaries and are not redesigned.

![Component diagram of the Contact Event Adapter](assets/01-component-diagram.svg)

*Source: [assets/01-component-diagram.svg](assets/01-component-diagram.svg). It is hand-laid-out SVG rather than Mermaid, because automatic layout of this many components crossed the main path and was unreadable at page size. The two sequence diagrams are Mermaid.*

**Reading the diagram:**
- The **thick blue path, numbered 1–13**, is one event's main processing path: publish → consume → lane → validate → dedup → transform → circuit breaker → rate limiter → provider client → provider → **one Aurora transaction** (ledger + outbox) → outbox publisher → results topic.
- **Red** edges are retry and poison isolation (the parked-customer manager).
- **Thin grey** edges are state reads and writes.
- **Dashed** edges are configuration and secrets.
- **Dashed-border** boxes are out of scope.
- **Observability** (OpenTelemetry → CloudWatch / X-Ray) is emitted by every adapter component and is omitted from the drawing for clarity.

## Components

| Component | Responsibility |
|---|---|
| **Kafka consumer group** `contact-adapter.<tenantId>` | One per tenant (at most 10). Reads **all 48 partitions** of the shared `crm.contact-events.v1`, processes only its own tenant's events and marks other tenants' events done without processing them, so one tenant can pause under back-pressure without blocking the others. Trade-off: every group reads the whole topic (up to 10× Kafka read traffic); a tenant router is a possible future optimisation, not part of the current design. Commits offsets at the low watermark, and pauses partitions under back-pressure. Runs the rebalance protocol: cooperative hand-off, `partition_lease` epoch fence, and reconciling `IN_FLIGHT` to a final outcome. |
| **Customer lane scheduler** | Splits each partition into per-customer lanes, with one in-flight event per customer and parallelism across customers. This is what keeps per-customer order without blocking unrelated customers. |
| **Schema validator** | Parses and validates the CloudEvents envelope (the canonical `id`) and `data` against the AWS Glue Schema Registry. |
| **Dedup / delivery-ledger lookup** | Looks up the CloudEvents `id` in `delivery_ledger`. An event that is already terminal or parked is marked done, with no new provider call. |
| **Event transformer** | Resolves the template version from the Template catalog cache, checks placeholders and consent, and builds the provider request. |
| **Circuit breaker / Rate limiter client** | Takes a token per HTTP attempt from the tenant's ElastiCache Redis bucket (90 rps, burst 10), with AIMD on 429. The circuit opens on a provider outage. |
| **Provider API client** | HTTPS with OAuth2, `Idempotency-Key`, the optional `sequence` (dispatchSeq), and a 5 s timeout. Classifies responses: 2xx, 429, 5xx, and 409 by provider code. |
| **Retry scheduler** | In-lane back-off (1 s up to 60 s, full jitter, 8 attempts or 10 min, frozen while the circuit is open). On exhaustion it hands over to the parked-customer manager. |
| **Parked-customer manager** | Parks a customer on a permanent failure or retry exhaustion, holds that customer's later events in `parked_event`, and drains them in offset order on release. Spills a hot customer with more than 100 buffered events behind an in-lane retry. Only the partition owner parks for a replay or drains: it polls `parked_customer` and `replay_request` every 1 s. |
| **Outbox publisher** | Publishes committed `outbox` rows (results and DLQ copies) to Kafka in order. Bounded by a cap, with back-pressure at 80% ([04 §4.10](04-event-contracts-and-json.md#410-data-models-aurora-postgresql-pseudo-ddl)). |
| **Aurora PostgreSQL** | The system of record for event state. Holds `delivery_ledger`, `customer_state` and `partition_lease`; the parked customer store (`parked_customer`) and parked event store (`parked_event`); the transactional `outbox`; and the append-only `operator_audit`. |
| **ElastiCache Redis** | Token buckets for the rate limiter, one per tenant (atomic Lua script). |
| **AWS Glue Schema Registry** | Input and result schemas, with BACKWARD compatibility. |
| **AWS Secrets Manager + AWS KMS** | Per-tenant OAuth2 client credentials, and encryption keys for Aurora, MSK and Redis. |
| **Output topics** | `contact.delivery-results.v1` (results, keyed by customerId) and `contact.events.dlq.v1` (an audit copy only, never re-consumed into the provider). |
| **Operator API + replay controls** | Tenant-scoped RETRY, REPLACE, SKIP and REDELIVER. Approvals, dry runs, and every action written to `operator_audit`. |

**Trust boundaries:**
- **CRM → MSK:** only the CRM principal can produce.
- **Adapter → provider:** public HTTPS with OAuth2 from a fixed egress IP.
- **Operator → Operator API:** SSO with tenant-scoped RBAC.
- **Internal hops:** IRSA workload identity and TLS. Data at rest is encrypted with AWS KMS.

## Security threats and controls

| Threat | Control | Where |
|---|---|---|
| A rogue producer injects or spoofs contact events | MSK IAM auth and ACLs: only the CRM principal can produce; `source` allowlist; schema validation | Kafka consumer group, Schema validator |
| A compromised pod or stolen credentials call the provider | IRSA per workload; per-tenant OAuth2 client credentials in Secrets Manager, rotated; fixed egress IP the provider allowlists | Provider API client |
| A tenant's operator sees or changes another tenant's customers | Tenant-scoped RBAC: the token's `tenants` claim must match `{tenantId}` in every path (`403 TENANT_NOT_AUTHORISED`) | Operator API |
| One operator replays or replaces messages alone | Four-eyes approval for REPLACE, SKIP, REDELIVER and bulk retry; dry runs; every action in the append-only `operator_audit` (INSERT grant only) | Operator API, Aurora |
| Personal data leaks through logs, traces or the DLQ | `parameters` are never logged or traced; operator views are redacted by default; KMS encryption at rest; restricted ACL on the DLQ | All components |
| Tampering with delivery state, or a stale pod writing late | Epoch-fenced transitions; the ledger is the system of record; `DUPLICATE_CONFLICT` pages on any payload change under the same id | Aurora, Parked-customer manager |
