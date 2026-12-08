# 1. Component Diagram: Contact Event Adapter

Scope: the adapter and its immediate dependencies only. The CRM and the messaging provider are shown as **Out of scope** boundaries and are not redesigned.

```mermaid
flowchart LR
  subgraph SRC["Source (Out of scope)"]
    CRM["CRM<br/>producer: key = customerId<br/>idempotent producer, acks=all"]
  end

  subgraph MSK["Amazon MSK (Kafka)"]
    IN[("crm.contact-events.v1<br/>48 partitions, key = customerId")]
    RES[("contact.delivery-results.v1<br/>key = customerId")]
    DLQ[("contact.events.dlq.v1<br/>audit copy, restricted ACL")]
  end

  subgraph ADP["Contact Event Adapter: one consumer group per tenant (contact-adapter.&lt;tenantId&gt;) on Amazon EKS"]
    CON["Consumer and lane scheduler<br/>per-customer lanes, low-watermark commit,<br/>pause/resume, CooperativeSticky rebalance"]
    VAL["Validator / Transformer<br/>schema, template, consent<br/>+ Template catalog cache"]
    RL["Rate limiter client<br/>+ circuit breaker (per tenant)"]
    PC["Provider client<br/>Idempotency-Key, 5 s timeout"]
    OBP["Outbox publisher<br/>per owned partition, in outbox_id order"]
    DRN["Parked drainer<br/>owner-only ordered release"]
    OPS["Operator API<br/>parked: retry / replace / skip, replays"]
  end

  subgraph DEP["Immediate dependencies"]
    DB[("Aurora PostgreSQL<br/>delivery_ledger, customer_state,<br/>parked_customer, parked_event,<br/>partition_lease, outbox, operator_audit")]
    RED[("ElastiCache Redis<br/>token bucket per tenant: 90 rps, burst 10")]
    SR["Glue Schema Registry<br/>BACKWARD compatibility"]
    SM["Secrets Manager + KMS<br/>OAuth2 client credentials, encryption keys"]
    OBS["OpenTelemetry → CloudWatch / X-Ray<br/>metrics, logs, traces, alerts"]
  end

  subgraph PRV["Messaging Provider (Out of scope)"]
    API["Provider API<br/>100 requests/s per tenant, 429 / 5xx"]
  end

  OPR(["Operator / Approver<br/>SSO + RBAC"])

  CRM -- "produce (IAM auth, CRM principal only)" --> IN
  IN -- "consume (IAM/IRSA, READ ACL)" --> CON
  CON --> VAL
  VAL -- "fetch schema (IAM/IRSA)" --> SR
  VAL --> RL
  RL -- "take token, atomic Lua (TLS, AUTH)" --> RED
  RL --> PC
  PC -- "HTTPS POST (TLS 1.2+, OAuth2 bearer)" --> API
  PC -. "client secret" .-> SM
  CON -- "fenced transitions, ledger, park, outbox (TLS, IAM auth)" --> DB
  DRN -- "drain held events in offset order" --> DB
  DRN --> VAL
  OBP -- "read unpublished outbox rows" --> DB
  OBP -- "publish (IAM/IRSA, WRITE ACL)" --> RES
  OBP -- "publish" --> DLQ
  OPR -- "HTTPS (OIDC, mTLS inside the mesh)" --> OPS
  OPS -- "RELEASE_REQUESTED, audit rows" --> DB
  ADP -. "OTLP" .-> OBS
```

## Legend

| Component | Responsibility |
|---|---|
| **Consumer and lane scheduler** | Reads its tenant's events from `crm.contact-events.v1` (consumer group `contact-adapter.<tenantId>`). It fans each partition out into per-customer lanes, with at most one in-flight event per customer. It commits offsets at the low watermark, pauses partitions under back-pressure, and runs the rebalance protocol (cooperative hand-off, `partition_lease` epoch fence, reconcile `IN_FLIGHT`). |
| **Validator / Transformer** | Validates against the Glue Schema Registry and the Template catalog cache (template ID, version, channel, placeholders) and checks consent. It maps the event to the provider request. |
| **Rate limiter client and circuit breaker** | Takes a token from the tenant's ElastiCache Redis bucket for every HTTP attempt. Applies AIMD on 429. Opens the circuit on an outage, which freezes the retry budget. |
| **Provider client** | Calls the provider with `Idempotency-Key`, `traceparent` and a 5 s timeout. Credentials come from Secrets Manager. |
| **Outbox publisher** | Publishes committed `outbox` rows (results and DLQ copies) to Kafka in order. Results are never lost between Aurora and Kafka. |
| **Parked drainer** | When a parked customer is released, the partition owner replays its held events in offset order through the normal pipeline. |
| **Operator API** | Lists and inspects parked customers (redacted), and runs RETRY, REPLACE, SKIP and replays. REPLACE, SKIP and redelivery need a second approver. Every action is written to `operator_audit`. |
| **Aurora PostgreSQL** | The source of truth for event state: the dedup ledger, the parked store (bounded), leases, the outbox and the audit log. |

**Trust boundaries:** CRM → MSK, where only the CRM principal can produce; adapter → provider, over public HTTPS with OAuth2 and a fixed egress IP; and operator → Operator API, using SSO with RBAC. All internal hops use workload identity (IRSA) and TLS. Data at rest is encrypted with KMS.
