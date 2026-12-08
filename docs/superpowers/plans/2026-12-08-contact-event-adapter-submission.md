# Contact Event Adapter Submission Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Produce the complete written submission for System Design Question 2. That means the component diagram, the normal-flow and poison-message sequences, the contracts with sample JSON, an explanation of at most two pages, and a question-to-answer map, all mechanically checked against the brief.

**Architecture:** The deliverables are Markdown files under `docs/`, with Mermaid diagrams and JSON code blocks. A small Node checker (`tools/check-docs.mjs`) is the "test suite". Each deliverable has a requirements entry in `tools/doc-requirements.json` listing its Mermaid block count and the phrases it must contain, and the checker validates every JSON block and every Mermaid diagram. `tools/build-pdf.mjs` renders the explanation to PDF and fails if it runs over 2 A4 pages. The tooling only checks documents; it is not product code.

**Tech Stack:** Markdown, Mermaid, Node 24 (ESM, no TypeScript), `@mermaid-js/mermaid-cli` (diagram validation, using the installed Edge as the browser), `marked` (Markdown → HTML), Microsoft Edge headless (`--print-to-pdf`).

**Spec:** `docs/superpowers/specs/2026-12-08-contact-event-adapter-design.md` (the source of truth for every value below). Brief: `docs/brief.md`.

## Global Constraints

- **No deployable code.** Use contract excerpts, pseudocode and data models only. The scripts in `tools/` validate the documents and are labelled as such.
- **Scope.** Cover only the adapter and its immediate dependencies: MSK, the EKS consumer groups, Aurora PostgreSQL, ElastiCache Redis, Glue Schema Registry, Secrets Manager/KMS, OpenTelemetry → CloudWatch/X-Ray, and the provider API. Never redesign the CRM, the AI application or the provider.
- **Exactly one** component diagram, **exactly one** normal-flow sequence, and **exactly one** poison-message sequence.
- **`docs/05-explanation.md` renders to ≤ 2 A4 pages** (10pt body, 15 mm margins).
- **Fixed values, copied verbatim from the spec:**
  - Topics: `crm.contact-events.v1` (48 partitions, keyed by customerId), `contact.delivery-results.v1`, and `contact.events.dlq.v1`.
  - Consumer group: `contact-adapter.<tenantId>`.
  - Token bucket: 90 rps, burst 10. Retry back-off: 1 s, 2 s, 4 s … capped at 60 s, with full jitter, for up to 8 attempts or 10 minutes, with the budget frozen while the circuit is open or the adapter is throttled.
  - Circuit breaker: opens when more than 50% of at least 20 calls in 30 s fail; one half-open probe every 30 s.
  - Buffers: 5,000 per partition, and 100 per customer before spilling. Parked caps: 10,000 per customer (soft) and 500k per tenant (hard).
  - Provider calls: timeout 5 s, `Idempotency-Key: eventId`, and `eventId:replayId` for replay redelivery.
  - Replay is capped at 20% of the tenant's tokens. The `RETRY_EXHAUSTED` auto-retry runs every 5 minutes.
- **Result statuses:** `DELIVERED | SUPPRESSED_NO_CONSENT | REJECTED | PARKED | SKIPPED`. The error codes are the 12 listed in spec §8.2, including `SEQUENCE_REGRESSION`. **Terminal statuses:** `DELIVERED`, `SUPPRESSED_NO_CONSENT` and `SKIPPED`. `REJECTED` and `PARKED` are **non-terminal**. `resultId = UUIDv5(namespace, eventId + ":" + transitionSeq)`, with one result per ledger transition.
- **Outbox:** every result and DLQ publication goes through the transactional outbox (an Aurora `outbox` table, then the outbox publisher, then Kafka). The offset is committed once the outcome is committed in Aurora.
- **Rebalance:** a cooperative hand-off (`CooperativeStickyAssignor`, stop dispatch, drain in-flight within 5 s + 1 s, release lease); an epoch fence on every transition, including `→ IN_FLIGHT`; reconcile `IN_FLIGHT` with the same `Idempotency-Key` before later events; self-fencing at 10 s of lost heartbeat.
- **Assumptions A1–A8**, as in spec §6. A3 includes 24 h idempotency-key retention. A2 caps tenants at 10, with the tenant router as the evolution path.
- **The C123 policy is strict.** E3 is held behind E2 until an operator RETRIES, REPLACES or SKIPS E2. REPLACE and SKIP need a second approver.
- **Commits:** Conventional Commits (`docs:`, `chore:`, `build:`), one per task minimum, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Work happens on branch `docs/design-spec` (or later feature branches). Never commit or push to `main`; the `.githooks/pre-push` hook enforces this.

## Review Focus

1. **Requirement drift between documents.** The same number (90 rps, 48 partitions, the caps) must agree across 01–06. → Task 7 adds `check:consistency`, which greps every doc for the forbidden alternatives (`100 rps` as a working rate, `retry-1m`).
2. **Sample JSON that contradicts the contract.** For example, a status outside the enum, or a missing `resultId`. → Task 5's checker rule validates each sample's `data.status` against the enum and checks for the required fields.
3. **Diagrams that parse but omit the mandatory scenario steps.** For example, the poison sequence missing the lease-epoch fence or the 20,000 other events. → The Task 4 requirement phrases.
4. **The explanation silently going over 2 pages after a late edit.** → `npm run check` always runs the PDF page count (Task 6), and Task 7 re-runs it.
5. **A brief item with no answer.** → Task 7's map is checked against every bullet in `docs/brief.md`: each brief line must appear in `06`.

---

### Task 1: Document checker and repo skeleton

**Files:**
- Create: `package.json`, `tools/check-docs.mjs`, `tools/doc-requirements.json`, `tools/fixtures/bad.md`, `README.md`
- Modify: `.gitignore` (create): `node_modules/`, `tmp/`

**Interfaces:**
- Produces: `node tools/check-docs.mjs [--render] [--only <path>]`. It exits 0 when everything passes, or 1 and prints one `FAIL <file>: <reason>` line per failure. Requirements schema: `{ "<path>": { "mermaid": <int>, "mustContain": [<string>...], "jsonStatusEnum"?: true } }`.
- npm scripts: `check` = `node tools/check-docs.mjs --render && node tools/build-pdf.mjs` (the PDF part is added in Task 6), and `check:fast` = `node tools/check-docs.mjs`.

- [ ] **Step 1: Write the failing fixture.** `tools/fixtures/bad.md` contains one ```` ```json ```` block with `{"a": 1,}` (a trailing comma) and one ```` ```mermaid ```` block with `flowchart LR\n  A -->`.
- [ ] **Step 2: Create `package.json`** (`"type": "module"`, `"private": true`, devDependencies `@mermaid-js/mermaid-cli` and `marked`, and the scripts above). Run `npm install` with `PUPPETEER_SKIP_DOWNLOAD=1`, so no browser is downloaded and Edge is used instead.
- [ ] **Step 3: Implement `tools/check-docs.mjs`.**
  - Extract fenced blocks with a regex over ```` ```(json|mermaid)\n([\s\S]*?)``` ````.
  - Check that the file exists, that the Mermaid block count equals `mermaid`, and that `JSON.parse` succeeds for every json block.
  - Check that every `mustContain` string is present (case-sensitive).
  - When `jsonStatusEnum` is set, every parsed object with `data.status` must have a value in the enum from the Global Constraints.
  - With `--render`, write each Mermaid block to `tmp/` and run `npx mmdc -i <f> -o <f>.svg -p tools/puppeteer.json`. `tools/puppeteer.json` sets `{"executablePath":"C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"}`. A non-zero exit is a FAIL.
  - `--only` limits the run to one path, and accepts paths not listed in the requirements (they are checked with defaults `mermaid: null`, meaning the count isn't checked).
- [ ] **Step 4: Run** `node tools/check-docs.mjs --render --only tools/fixtures/bad.md`. Expected: exit 1, with two FAIL lines, one for JSON and one for Mermaid.
- [ ] **Step 5: Write `README.md`.** Include the title, a one-paragraph summary, a table of contents linking to the brief and to `docs/01`–`06` (files not yet created are fine), "How to verify: `npm install` then `npm run check`", and a note that `tools/` contains document checks, not product code. Add `README.md` to the requirements with `mustContain: ["docs/brief.md", "npm run check"]`.
- [ ] **Step 6: Run** `npm run check:fast -- --only README.md`. Expected: exit 0.
- [ ] **Step 7: Commit:** `build(tools): add document checker for submission deliverables`, then `docs(readme): add submission index`.

### Task 2: Component diagram (`docs/01-component-diagram.md`)

**Files:** Create `docs/01-component-diagram.md`. Modify `tools/doc-requirements.json`.

**Interfaces:** Consumes `check-docs.mjs` (Task 1).

- [ ] **Step 1: Add the requirement.**
  - `mermaid: 1`
  - `mustContain`: `"crm.contact-events.v1"`, `"contact.delivery-results.v1"`, `"contact.events.dlq.v1"`, `"contact-adapter.<tenantId>"`, `"Aurora PostgreSQL"`, `"ElastiCache Redis"`, `"Glue Schema Registry"`, `"Secrets Manager"`, `"Operator API"`, `"partition_lease"`, `"Outbox publisher"`, `"outbox"`, `"Template catalog"`, `"Out of scope"`
- [ ] **Step 2: Run** `npm run check:fast -- --only docs/01-component-diagram.md`. Expected: FAIL (file missing).
- [ ] **Step 3: Write the document.** It has one `flowchart LR` with three subgraphs: **Source (out of scope)** containing the CRM; **Contact Event Adapter (per-tenant consumer group on EKS)**, containing these internals: Consumer and lane scheduler, Validator/Transformer (with Template catalog cache), Rate limiter client and circuit breaker, Provider client, Outbox publisher, Parked drainer, Operator API; and **Immediate dependencies**, containing MSK topics ×3, Aurora (`delivery_ledger`, `customer_state`, `parked_customer`, `parked_event`, `partition_lease`, `outbox`, `operator_audit`), Redis token bucket, Glue Schema Registry, Secrets Manager/KMS, OTel → CloudWatch/X-Ray, and the Messaging Provider API (out of scope). Edges are labelled with the protocol and the identity used (IAM/IRSA, OAuth2, mTLS/TLS 1.2+). Under the diagram, add a 6–10-line legend explaining each component's responsibility, and one line on the trust boundaries.
- [ ] **Step 4: Run** `npm run check:fast -- --only docs/01-component-diagram.md`, then `node tools/check-docs.mjs --render --only docs/01-component-diagram.md`. Expected: exit 0 for both.
- [ ] **Step 5: Commit** `docs(diagram): add adapter component diagram`.

### Task 3: Normal-flow sequence (`docs/02-sequence-normal.md`)

**Files:** Create `docs/02-sequence-normal.md`. Modify `tools/doc-requirements.json`.

- [ ] **Step 1: Add the requirement.**
  - `mermaid: 1`
  - `mustContain`: `"Idempotency-Key"`, `"low watermark"`, `"token"`, `"delivery_ledger"`, `"DELIVERED"`, `"traceparent"`, `"Retry-After"`, `"commit"`, `"outbox"`, `"epoch"`, `"IN_FLIGHT"`, `"transitionSeq"`
- [ ] **Step 2: Run** the check for the file. Expected: FAIL.
- [ ] **Step 3: Write the document.** It is one `sequenceDiagram`. Participants: MSK input, Adapter (lane), Schema Registry, Aurora, Redis, Provider, MSK results.
  - The steps follow spec §7.1, 1–9: poll, ledger dedup lookup, parked check, validate plus consent, transform, take a token, then a fenced `→ IN_FLIGHT` write, then POST with `Idempotency-Key` and `traceparent`, then 2xx. One transaction then sets the ledger `IN_FLIGHT→DELIVERED` (fenced by version and epoch) and inserts the outbox row (`transitionSeq`). Commit the offset at the low watermark; the outbox publisher then sends the row to `contact.delivery-results.v1`.
  - Add a second `alt` block for a rebalance: the old owner stops dispatch, drains in-flight and releases the lease; the new owner bumps the epoch and reconciles `IN_FLIGHT` with the same `Idempotency-Key`.
  - Include one `alt` block for 429: honour `Retry-After`, apply the AIMD rate decrease, and don't consume an attempt.
  - Add a numbered narrative of at most 12 lines below the diagram.
- [ ] **Step 4: Run** the fast check and the render check. Expected: exit 0.
- [ ] **Step 5: Commit** `docs(sequence): add normal-flow sequence`.

### Task 4: Poison-message sequence (`docs/03-sequence-poison.md`)

**Files:** Create `docs/03-sequence-poison.md`. Modify `tools/doc-requirements.json`.

- [ ] **Step 1: Add the requirement.**
  - `mermaid: 1`
  - `mustContain`: `"C123"`, `"E1"`, `"E2"`, `"E3"`, `"20,000"`, `"TEMPLATE_PARAM_MISSING"`, `"epoch"`, `"parked_customer"`, `"contact.events.dlq.v1"`, `"blockedByEventId"`, `"RETRY"`, `"REPLACE"`, `"SKIP"`, `"approver"`, `"RELEASE_REQUESTED"`, `"oldest_parked_age"`, `"outbox"`, `"terminal=false"`, `"transitionSeq"`, `"customer_blocked_duration"`
- [ ] **Step 2: Run** the check. Expected: FAIL.
- [ ] **Step 3: Write the document.** It is one `sequenceDiagram` covering spec §7.6, steps 1–6:
  - E1 delivered.
  - E2 fails validation and is never retried. In one transaction fenced by the lease epoch: the ledger is set to `REJECTED`, the `parked_customer` row is inserted, and E2 is stored in `parked_event`. The same transaction inserts outbox rows for the `REJECTED` result (`terminal=false`, `parked=true`) and the DLQ copy. The offset is marked done, and the outbox publisher emits both rows.
  - E3 is held and a `PARKED` result (`terminal=false`, `blockedByEventId=E2`) is written to the outbox in one transaction. The offset is marked done.
  - A `par` block shows the 20,000 other-customer events delivered at about 90 rps (about 220 s).
  - The alerts fire: `oldest_parked_age > 15 min`, then `customer_blocked_duration` escalation at 1 h and 4 h.
  - The operator picks RETRY, REPLACE or SKIP. REPLACE and SKIP need an approver, and every action is written to `operator_audit`.
  - `RELEASE_REQUESTED`, then the partition owner drains E2 (or E2′) and then E3 in order. Each new transition gets a higher `transitionSeq`; for example, E2 goes REJECTED (seq 2), then DELIVERED (seq 4). Then the customer is unparked.
  - Below the diagram, add a 5-line "Why ordering holds" note and a 3-line "Zombie-owner fence" note.
- [ ] **Step 4: Run** the fast check and the render check. Expected: exit 0.
- [ ] **Step 5: Commit** `docs(sequence): add C123 poison-message sequence`.

### Task 5: Contracts and sample JSON (`docs/04-contracts.md`)

**Files:** Create `docs/04-contracts.md`. Modify `tools/doc-requirements.json`.

- [ ] **Step 1: Add the requirement.**
  - `mermaid: 0`
  - `jsonStatusEnum: true`
  - `mustContain`: `"specversion"`, `"com.crm.contact.requested"`, `"com.adapter.contact.delivery-result"`, `"dataschema"`, `"tenantid"`, `"correlationid"`, `"customersequence"`, `"resultId"`, `"UUIDv5"`, `"BACKWARD"`, `"UNSUPPORTED_VERSION"`, `"DUPLICATE_CONFLICT"`, `"SKIPPED_BY_OPERATOR"`, `"CONSENT_NOT_GRANTED"`, `"SEQUENCE_REGRESSION"`, `"transitionSeq"`, `"templateversion"`, `"Terminal?"`, `"outbox"`, `"404 CUSTOMER_NOT_PARKED"`, `"412 VERSION_MISMATCH"`, `"delivery_ledger"`, `"parked_event"`, `"partition_lease"`, `"operator_audit"`
- [ ] **Step 2: Run** the check. Expected: FAIL.
- [ ] **Step 3: Write the sections, in this order.**
  1. **Input envelope.** A field table covering name, type, required, meaning and source, per spec §8.1, plus a JSON Schema excerpt.
  2. **Sample inputs** (json blocks): E1, E2 (with a parameter missing, so it fails `TEMPLATE_PARAM_MISSING`), E3 for C123, and E4 for another customer, C987, with consent `WITHDRAWN`.
  3. **Result event.** A field table per spec §8.2.
  4. **Sample results** (json blocks): E1 `DELIVERED`, E2 `REJECTED` (`parked: true`, reason `VALIDATION`/`TEMPLATE_PARAM_MISSING`), E3 `PARKED` (`blockedByEventId` set to E2's id, `terminal: false`), E4 `SUPPRESSED_NO_CONSENT`, and **E2 after RETRY**: `DELIVERED` with a higher `transitionSeq` and a different `resultId`, showing that REJECTED was non-terminal.
  5. **Status and error semantics.** A table of status → terminal?, then the binding status table from spec §8.2 (Status | Terminal? | Meaning | Can be followed by), then an error code → category → retryable? → action table for all 12 codes.
  6. **Versioning rules.**
  7. **Kafka message headers and keys** for the three topics.
  8. **Provider request excerpt:** `POST /v1/messages` with headers `Authorization: Bearer`, `Idempotency-Key` and `traceparent`, and a body. Label it "illustrative; the provider's real contract is not redesigned".
  9. **Operator API excerpt**, with roles and error codes, per spec §7.8.
  10. **Data models:** DDL-style table definitions for the seven tables (`delivery_ledger`, `customer_state`, `parked_customer`, `parked_event`, `partition_lease`, `outbox`, `operator_audit`), per spec §7.1, §7.2, §7.4, §7.5 and §9.
  - All IDs are UUIDs. Every timestamp is RFC 3339 UTC. Each sample's `customerId`, `eventId` and `correlationId` are consistent with the matching input.
- [ ] **Step 4: Run** the fast check. Expected: exit 0, with every json block parsing and every status valid.
- [ ] **Step 5: Commit** `docs(contracts): add event envelope, result event and sample JSON`.

### Task 6: Two-page explanation (`docs/05-explanation.md`) and PDF

**Files:** Create `docs/05-explanation.md`, `tools/build-pdf.mjs`, `tools/print.css`, and `submission/explanation.pdf` (a generated file, committed so reviewers can see the page count). Modify `tools/doc-requirements.json` and `package.json` (the `check` script).

**Interfaces:**
- Produces: `node tools/build-pdf.mjs [--max-pages 2]`, which writes `submission/explanation.pdf` and prints `PAGES <n>`. It exits 1 if n > max.

- [ ] **Step 1: Add the requirement.**
  - `mermaid: 0`
  - `mustContain`: `"## Ordering"`, `"## Scaling"`, `"## Recovery"`, `"## Assumptions"`, `"90 rps"`, `"48 partitions"`, `"low watermark"`, `"epoch"`, `"circuit"`, `"frozen"`, `"Idempotency-Key"`, `"C123"`, `"backlog / (90 − tenant inflow)"`, `"uncontrolled queue"`, `"Security"`, `"Observability"`, `"outbox"`, `"reconcile"`, `"CooperativeSticky"`, `"A8"`, `"residual"`
- [ ] **Step 2: Implement `tools/build-pdf.mjs`.**
  - Convert with `marked` to HTML that links `tools/print.css` (`@page { size: A4; margin: 15mm }`, body 10pt, tables 9pt).
  - Write it to `tmp/explanation.html`.
  - Run `msedge --headless=new --disable-gpu --no-pdf-header-footer --print-to-pdf=<abs path> <file URL>`.
  - Count pages with `/\/Type\s*\/Page(?!s)/g` on the PDF bytes (latin1).
- [ ] **Step 3: Run** `node tools/build-pdf.mjs` while the doc is missing. Expected: exit 1 (no file).
- [ ] **Step 4: Write the explanation.** Sections and their content:
  - **Ordering:** the source-order precondition (A1), key equals customerId, per-customer lanes, offset commits at the low watermark, parking, and the rebalance protocol (cooperative hand-off, epoch fence, reconcile `IN_FLIGHT`, self-fence), with the residual limit stated.
  - **Scaling:** 48 partitions, pods and the HPA, per-tenant groups, 90 rps per tenant, the in-flight calculation, the burst and outage arithmetic including the drain formula, and why the broker is a bounded buffer rather than an uncontrolled queue.
  - **Recovery:** dedup, the idempotency key (24 h) and the transactional outbox, the retry and back-off table, the circuit with the budget frozen, DLQ and parking, the C123 walkthrough in 5 lines, replay controls, and the caps.
  - **Security:** one compact paragraph.
  - **Observability:** the 3-row diagnosis matrix plus the alerts.
  - **Assumptions:** A1–A7, one line each.
  - Prefer tables to prose. Link to 01–04 for detail rather than repeating it.
- [ ] **Step 5: Run** `npm run check:fast -- --only docs/05-explanation.md && node tools/build-pdf.mjs`. Expected: exit 0 and `PAGES 1` or `PAGES 2`. If it shows 3 or more, cut wording, never substance, and move supporting detail to 04 with a link.
- [ ] **Step 6: Update** the `check` script so it also runs `node tools/build-pdf.mjs`.
- [ ] **Step 7: Commit** `docs(explanation): add two-page ordering, scaling and recovery explanation`, then `build(tools): render explanation PDF and enforce two-page limit`.

### Task 7: Question map, consistency check and final verification

**Files:** Create `docs/06-design-question-map.md`. Modify `tools/check-docs.mjs`, `tools/doc-requirements.json` and `README.md`.

**Interfaces:**
- Produces: a `--brief-coverage` flag on `check-docs.mjs`. Every non-heading bullet and numbered line in `docs/brief.md` (excluding "Repository rules") must appear verbatim in the first column of a table in `06`. A `--consistency` flag fails if any `docs/0*.md` file contains a forbidden string: `"retry-1m"` on any line not containing "Rejected", or `"100 rps"` / `"100 requests/s"` without "per tenant" on the same line.

- [ ] **Step 1: Implement both flags**, and add them to the `check` script.
- [ ] **Step 2: Run** `node tools/check-docs.mjs --brief-coverage`. Expected: FAIL (06 missing).
- [ ] **Step 3: Write `06`.** It has three tables, each with the columns *Brief item (verbatim) | Where answered (relative link with anchor) | One-line answer*:
  - design questions 1–6 plus the mandatory scenario;
  - the submission-required items;
  - scope boundaries plus evaluation criteria plus the technology choice.
- [ ] **Step 4: Update** `README.md` with a final links table and a 5-line "Key decisions" summary (Kafka on MSK, per-customer lanes plus parking, strict C123 hold, per-tenant groups, a bounded broker buffer).
- [ ] **Step 5: Run** `npm run check`. Expected: exit 0, covering every requirement, every Mermaid render, brief coverage, consistency, and `PAGES ≤ 2`.
- [ ] **Step 6: Commit** `docs(map): map every brief item to its answer`, then `build(tools): add brief-coverage and consistency checks`.

### Task 8: Publish through a pull request

**Files:** none.

- [ ] **Step 1: Ask the user** whether to create the GitHub repo, and whether it should be public (branch protection is free) or private (paid plan needed; otherwise rely on the hook). This is outward-facing, so nothing is created without a yes.
- [ ] **Step 2: Create the repo** with `gh repo create <name> --<visibility>`. Create `main` on GitHub from an empty initial commit made with the GitHub API, not by pushing to main (`gh api repos/{owner}/{repo}/contents/.gitkeep -X PUT` with message `chore: initialise repository`). Set main as the default branch. Where the plan allows, add branch protection requiring a PR (`gh api -X PUT repos/{owner}/{repo}/branches/main/protection …`).
- [ ] **Step 3: Rebase** `docs/design-spec` onto `origin/main` if needed, push the branch, and verify that `git push origin HEAD:main` is rejected by the hook (expected: `pre-push: direct pushes to main are blocked`).
- [ ] **Step 4: Open the PR** with `gh pr create --base main` and a summary listing the deliverables, ending with the Claude Code attribution line. Do not merge; the user merges.
