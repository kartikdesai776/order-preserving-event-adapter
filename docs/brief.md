# Brief: System Design Question 2 (transcribed from the candidate pack)

## Business Problem
A CRM publishes customer-contact events. An external messaging provider must receive them in order for each customer. The broker provides at-least-once delivery, and the provider can be slow or temporarily unavailable.

**What you need to achieve:** Design an event adapter that consumes contact events, validates and transforms them, calls the provider API, and records a reliable delivery result without blocking unrelated customers.

## Given Technical Constraints
| Constraint | Given value |
|---|---|
| Input | Pub/Sub, Kafka or equivalent; at-least-once delivery |
| Partitioning requirement | Ordering is required per customer, not globally |
| Traffic | 1,000 events/second peak; bursts up to 3,000/second for 2 minutes |
| Provider API | 100 requests/second per tenant; HTTP 429 and 5xx possible |
| Availability | Provider may be unavailable for up to 30 minutes |
| Payload | Event ID, customer ID, template ID, parameters, channel and consent status |

## Your Design Question
1. Draw the consume, transform, throttle, deliver and result-publication flow.
2. Define the input event envelope and the delivery-result event. Include identifiers and versioning.
3. Explain partitioning and concurrency so events remain ordered per customer while throughput scales horizontally.
4. Design deduplication, retry with back-off, rate limiting and dead-letter handling.
5. Explain what happens when one customer has a poison message. Other customers must continue.
6. Define replay controls and the observability needed to distinguish backlog, provider throttling and invalid events.

## Mandatory Failure Scenario
Your design must resolve this: For customer C123, event E2 repeatedly fails validation after E1 succeeds, while E3 and 20,000 events for other customers are waiting.

## Submission Required
- One component diagram
- One normal-flow sequence and one poison-message sequence
- Sample input and output event JSON
- A maximum two-page explanation of ordering, scaling and recovery

## Scope Boundaries
- Do not redesign the AI application, source system or third-party platform.
- Do not create a full enterprise target architecture. Focus on the stated integration service and its immediate dependencies.
- Do not write deployable code. Contract excerpts, pseudocode and data models are sufficient.
- State any assumption that materially changes correctness or capacity.

## What We Will Evaluate
- Boundary clarity: the candidate solves the stated problem without redesigning unrelated systems.
- Contract quality: identifiers, API/event fields, status and error semantics are concrete.
- Distributed-systems correctness: retries, idempotency, ordering, concurrency and recovery are handled explicitly.
- Security: service identity, authorisation, validation, sensitive data and audit are addressed.
- Operability: correlation, metrics, logs, alerts and a diagnosable failure path are present.
- Back-pressure design: the solution respects the provider limit without turning the broker or database into an uncontrolled queue.

**Technology choice:** You may use GCP, Azure, AWS or technology-neutral components. Name the products you choose and explain only the decisions that materially affect the design.

## Repository rules (from the task instructions)
- No direct commits to main: block or avoid direct pushing to the main branch.
- Semantic commits: commit hygiene is evaluated.
