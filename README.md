# Contact Event Adapter: System Design Question 2 Submission

This repo designs the integration service that consumes CRM customer-contact events from Kafka (Amazon MSK). It validates and transforms each event, calls the external messaging provider within its 100 requests/s per-tenant limit, and records a reliable delivery result. Events stay in order **per customer**. A poison event parks only its own customer, so unrelated customers keep flowing. Provider throttling and outages are absorbed as a bounded, monitored Kafka backlog. Neither the database nor the broker becomes an uncontrolled queue.

## Contents

| # | Deliverable | File |
|---|---|---|
| — | The brief (verbatim) | [docs/brief.md](docs/brief.md) |
| 1 | Component diagram | [docs/01-component-diagram.md](docs/01-component-diagram.md) |
| 2 | Normal-flow sequence | [docs/02-sequence-normal.md](docs/02-sequence-normal.md) |
| 3 | Poison-message sequence (C123) | [docs/03-sequence-poison.md](docs/03-sequence-poison.md) |
| 4 | Contracts, sample input and output JSON, data models | [docs/04-contracts.md](docs/04-contracts.md) |
| 5 | Two-page explanation: ordering, scaling, recovery | [docs/05-explanation.md](docs/05-explanation.md) ([PDF](submission/explanation.pdf)) |
| 6 | Map from every brief item to its answer | [docs/06-design-question-map.md](docs/06-design-question-map.md) |
| — | Design spec (full reasoning) | [docs/superpowers/specs/2026-12-08-contact-event-adapter-design.md](docs/superpowers/specs/2026-12-08-contact-event-adapter-design.md) |

## How to verify

```
npm install
npm run check
```

`npm run check` validates every deliverable. It confirms the required content is present, that every JSON sample parses and uses only valid statuses, that every Mermaid diagram renders, that every brief item is mapped to an answer, and that the explanation fits in 2 A4 pages.

`tools/` contains these **document checks only**. It is not product code, and the brief asks for no deployable code.

## Repository rules

- Changes reach `main` only through pull requests. `.githooks/pre-push` blocks direct pushes to `main`; enable it with `git config core.hooksPath .githooks`.
- Commits follow [Conventional Commits](https://www.conventionalcommits.org/).
