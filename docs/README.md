# Documentation

Documentation for the Bedrock Traffic Shaper, organized by audience.

The tree is split three ways:

- [`guide/`](guide/) — task references that complement the root README Quick start: configuration, the invoke API contract, and regional/partition notes.
- [`solution/`](solution/) — the **rate limiter itself**: how it works, how to operate it, and why it is built this way.
- [`testing/`](testing/) — **testing**: how to reproduce or extend the load tests, and the authoritative results.

Two files sit at the top of `docs/`: [`bedrock-inference-endpoints.md`](bedrock-inference-endpoints.md)
(the four Bedrock inference paths and their quota names) and [`blog.md`](blog.md) (a copy of the
published article).

## Where to start (by audience)

| You are a… | Start here | Then |
|------------|-----------|------|
| **Adopter** (deploy and run the shaper) | Root [`README.md`](../README.md) → Quick start | [`guide/configuration.md`](guide/configuration.md), [`solution/architecture.md`](solution/architecture.md), [`solution/cost-model.md`](solution/cost-model.md) |
| **Operator** (run it in production) | [`solution/runbook.md`](solution/runbook.md) | [`solution/production-hardening.md`](solution/production-hardening.md) |
| **Contributor** (change the code) | [`solution/architecture.md`](solution/architecture.md) | [`solution/adr/`](solution/adr/), [`solution/design/`](solution/design/), [`../SECURITY.md`](../SECURITY.md) |
| **Load-tester** (measure it) | [`testing/README.md`](testing/README.md) | [`testing/results.md`](testing/results.md) |

## Guide docs (`guide/`)

| Doc | Contents |
|-----|----------|
| [`configuration.md`](guide/configuration.md) | Every model-config field, the model-alias table, and worked examples (including forcing queueing). |
| [`invoke-api.md`](guide/invoke-api.md) | The `POST /invoke` request/response contract, SigV4 auth, and the 200/429/503 outcome semantics. |
| [`regional-considerations.md`](guide/regional-considerations.md) | Choosing the deploy Region and confirming Bedrock model availability there. |

## Solution docs (`solution/`)

| Doc | Contents |
|-----|----------|
| [`architecture.md`](solution/architecture.md) | Canonical "how it works": components, Step Functions callback flow, capacity model, single-table schema and admission gate. |
| [`runbook.md`](solution/runbook.md) | Operator runbook — alarm response, normal baselines, latency SLAs, inspection/log commands, DLQ consumer guidance, key configuration. |
| [`cost-model.md`](solution/cost-model.md) | Infrastructure cost analysis. |
| [`production-hardening.md`](solution/production-hardening.md) | A dated 2026-03 hardening plan (historical; see `architecture.md` for current behavior). |
| [`adr/`](solution/adr/) | Architecture Decision Records (ADR-001 phased approach → 002 MVP → 003 production-ready → 004 counter write-sharding → 005 consumption-read elimination). |
| [`design/`](solution/design/) | Design rationale notes referenced by the ADRs (leaky-bucket optimization, queue-processor triggers, hot-partition fix validation) — indexed by [`design/README.md`](solution/design/README.md). |

## Testing docs (`testing/`)

| Doc | Contents |
|-----|----------|
| [`README.md`](testing/README.md) | Testing index and how to read a success rate. |
| [`results.md`](testing/results.md) | Authoritative load-test results, including the primary-evidence appendix. |

## Diagrams

Architecture diagrams live in [`../architecture/`](../architecture/): the editable
`traffic-shaper-architecture-v2.drawio` source plus rendered `.png` and `.svg`. (Older
`.svg` files in that folder predate the current design.)
