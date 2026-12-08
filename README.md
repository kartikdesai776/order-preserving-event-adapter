# Contact Event Adapter: System Design Question 2 Submission

This repo designs the integration service that consumes CRM customer-contact events from Kafka (Amazon MSK). It validates and transforms each event, calls the external messaging provider within its 100 requests/s per-tenant limit, and records a reliable delivery result. Events stay in order **per customer**. A poison event parks only its own customer, so unrelated customers keep flowing. Provider throttling and outages are absorbed as a bounded, monitored Kafka backlog. Neither the database nor the broker becomes an uncontrolled queue.

## Contents

| # | Deliverable | File |
|---|---|---|
| — | The brief (verbatim) | [docs/brief.md](docs/brief.md) |
| 1 | Component diagram (hand-laid-out SVG) | [docs/01-component-diagram.md](docs/01-component-diagram.md) |
| 2 | Normal-flow sequence | [docs/02-normal-flow-sequence.md](docs/02-normal-flow-sequence.md) |
| 3 | Poison-message sequence (C123) | [docs/03-poison-message-sequence.md](docs/03-poison-message-sequence.md) |
| 4 | Contracts, sample input and output JSON, data models | [docs/04-event-contracts-and-json.md](docs/04-event-contracts-and-json.md) |
| 5 | Two-page explanation: ordering, scaling, recovery | [docs/05-system-design-explanation.md](docs/05-system-design-explanation.md) ([PDF](docs/05-system-design-explanation.pdf)) |
| 6 | Requirement mapping and final checklist | [docs/06-requirement-mapping.md](docs/06-requirement-mapping.md) |
| — | **Combined submission** (cover, 01–06; diagrams on A3 pages) | [submission/Final-Submission.pdf](submission/Final-Submission.pdf) |
| — | Design spec (full reasoning) | [docs/superpowers/specs/2026-12-08-contact-event-adapter-design.md](docs/superpowers/specs/2026-12-08-contact-event-adapter-design.md) |

## Key decisions

1. **Kafka on Amazon MSK, keyed by customerId**, with 48 partitions. Per-customer lanes inside each partition give per-customer order and parallelism across customers.
2. **Park, don't block.** A failing customer's blocking event and every later event for that customer move to a bounded parked store. The partition and all other customers keep flowing.
3. **A strict hold for C123.** E3 waits behind E2 until an operator retries, replaces or skips E2 (replace and skip need an approver). The owner then drains them in order.
4. **One consumer group per provider tenant** (at most 10), with a 90 rps token bucket each. Provider throttling or an outage pauses consumption, so the backlog stays in Kafka: bounded and alerted, never an uncontrolled queue.
5. **Correctness under failure:** epoch-fenced transitions, `IN_FLIGHT` reconciled to a final outcome on rebalance, the provider `Idempotency-Key`, and a transactional outbox for results and the DLQ.
6. **Conditional provider ordering.** Order at the provider across a rebalance holds if the provider meets P1 (keys kept ≥ 24 h), P2 (no parallel processing of one key) and P3 (2xx order = dispatch order). Without P2, the residual risk is one duplicate or reorder per affected customer per unclean rebalance.
7. **Stated capacity limits.** The ceiling is 900 rps (10 tenants × 90). 1,000/s is a temporary peak absorbed as Kafka lag; sustained demand must stay below 900/s overall and 90/s per tenant.

This is a design. Nothing has been implemented, deployed or load-tested; capacity figures are calculations.

## How to verify

```
npm install
npm run check
```

`npm run check` validates every deliverable. It confirms the required content is present, that every JSON sample parses and uses only valid statuses, that every Mermaid diagram renders, that every brief item is mapped to an answer, and that the explanation fits in 2 A4 pages. It then builds `submission/Final-Submission.pdf`. It needs Microsoft Edge at its default Windows path for PDF printing.

`tools/` contains these **document checks only**. It is not product code, and the brief asks for no deployable code.

## Repository rules

- Changes reach `main` only through pull requests. `.githooks/pre-push` blocks direct pushes to `main`; enable it with `git config core.hooksPath .githooks`.
- Commits follow [Conventional Commits](https://www.conventionalcommits.org/).
