# Bedrock Traffic Shaper

A distributed, semaphore-style rate limiter for **Amazon Bedrock**, built entirely on AWS-native
services (API Gateway, Step Functions, Lambda, DynamoDB, EventBridge, S3, SQS, KMS). When a burst of requests exceeds a model's quota, the shaper **queues the overflow and drains it at the model's RPM/TPM pace** (85% of quota by default) instead of rejecting it — trading latency for reliability so asynchronous GenAI workloads stop losing requests to throttling. Every request resolves to exactly one client-readable terminal outcome.

**Background:** This project accompanies a two-part AWS Builder Center series. [Part 1 — *Managing Traffic Spikes with Amazon Bedrock: Why Traditional Retry Patterns Fail*](https://builder.aws.com/content/34CVjaGLlDJXGBUv15vR3dLnoy2/managing-traffic-spikes-with-amazon-bedrock-why-traditional-retry-patterns-fail-part-1) frames the problem this repository solves. [Part 2 — *Building a Resilient Inference Engine is Essential for GenAI Workloads*](https://builder.aws.com/content/3DgcVkGOGQWumJouGwVKKdP9yyW/building-a-resilient-inference-engine-is-essential-for-genai-workloads) is the narrative walkthrough with traffic-pattern scenarios and load-test results (local copy: [`docs/blog.md`](docs/blog.md)).

## The problem

GenAI traffic is spiky: requests arrive in bursts, not at a steady rate. The usual answer is client-side retry logic — exponential backoff with jitter — which degrades under real load. Retries pile onto an already-throttled endpoint, amplify call volume, burn the quota legitimate requests need, and still drop a meaningful fraction of them. Tuning does not fix it: every client reacts to the same `429` at the same moment.

## The solution

The shaper puts a single **admission gate** in front of Bedrock where each request is admitted against a per-model capacity budget computed from a **sliding-window read** of recent consumption. Requests that fit the budget go straight to Bedrock; requests that don't are enqueued and drained by a background processor paced to the model's requests-per-minute and tokens-per-minute quota. A Step Functions callback (`waitForTaskToken`) holds each request open so both the immediate and queued paths resume the *same* execution with a full Bedrock response.

The result is deterministic backpressure instead of retry storms: overflow waits in a FIFO queue
rather than hammering a throttled endpoint. This suits **asynchronous workloads where reliability matters more than per-request latency**.

## Architecture

![Traffic Shaper architecture — Ingress Security · Ingress &amp; Orchestration · Compute · State · Terminal Outcomes](architecture/traffic-shaper-architecture-v2.png)

> **Editable source:** [`architecture/traffic-shaper-architecture-v2.drawio`](architecture/traffic-shaper-architecture-v2.drawio)
> (open in [diagrams.net](https://app.diagrams.net)); an [SVG render](architecture/traffic-shaper-architecture-v2.svg) is also checked in.
> Older `.svg` files under [`architecture/`](architecture/) predate this design (they still show the removed CloudFront edge).

A request flows through the system in the order below; the numbers map to the component table that follows.

1. **API Gateway** (regional REST) receives `POST /invoke` with IAM/SigV4 auth and integrates *directly* with Step Functions `StartExecution` — no ingress Lambda proxy.
2. **WAFv2** (regional web ACL on the `prod` stage) rate-limits per tenant / per IP at the door.
3. **Step Functions** opens a `waitForTaskToken` callback and owns the request for its whole lifecycle.
4. **Budget Manager** admits against a sliding-window budget — under budget goes straight to Bedrock, over budget is enqueued.
5. **Bedrock Processor** calls Bedrock, reconciles token estimates, writes the body to **S3**, records the terminal status in **DynamoDB**, and sends the SFN callback.
6. **Queue Processor** drains the FIFO queue at the model's RPM/TPM pace for the enqueued overflow.
7. **`GET /result/{request_id}`** (Result Lambda) returns the request's terminal outcome (200 / 429 / 503 / 504).

| # | Component | Role |
|---|-----------|------|
| 1 | **API Gateway (REST, regional)** | `POST /invoke` ingress (`AWS_IAM` / SigV4), integrated directly with Step Functions `StartExecution` — no Lambda proxy at the front door. `GET /result/{request_id}` is a separate Lambda-proxy poll endpoint. |
| 2 | **WAFv2 web ACL (REGIONAL)** | Associated to the API Gateway `prod` stage. Per-tenant rate limit keyed on the `X-Tenant-ID` request header, plus a per-IP fallback limit. |
| 3 | **Step Functions** | One Standard execution per request (`ReserveBudget` → `Success`), using the `waitForTaskToken` callback pattern. 65-minute timeout; X-Ray tracing enabled. |
| 4 | **Budget Manager Lambda** | Admission gate — reads recent consumption over a sliding window and either admits (invokes Bedrock Processor) or enqueues the overflow. |
| 5 | **Bedrock Processor Lambda** | Backend-aware Bedrock caller for both immediate and queued paths. Reconciles token estimates to actuals, persists the completion to S3, writes the terminal status, then sends the SFN callback. |
| 6 | **Queue Processor Lambda** | Event-driven, single-owner (lock-guarded) background drain, paced to the model's RPM/TPM. |
| 7 | **Result Lambda** | Serves `GET /result/{request_id}` — reads the terminal-status item and presigns the S3 output. |
| 8 | **DynamoDB single table** | Unified state: model config, burst/queue consumption records, queue items, processor locks, and per-request terminal status. Streams enabled (`NEW_AND_OLD_IMAGES`). |
| 9 | **S3 output bucket** | Holds inference completion bodies (customer-managed KMS, 2-day lifecycle expiry). The status item stores only an `output_ref`. |
| 10 | **SQS DLQ** | Captures failed asynchronous Bedrock invocations for inspection. |
| 11 | **Outcome Stream Lambda** | DynamoDB Streams handler; the single authoritative emitter of the `RequestOutcome` metric. |
| 12 | **Finalizer Lambda** | EventBridge target on SFN status changes (`FAILED`/`TIMED_OUT`/`ABORTED`) — records a terminal outcome when no per-request writer committed one. |
| 13 | **KMS CMK** | Customer-managed key encrypting the table, output bucket, DLQ, log groups, and Lambda environment. |

Full walkthrough — schema, callback flow, sliding-window admission, and 429-vs-503 classification —
in [`docs/solution/architecture.md`](docs/solution/architecture.md).

## Outcome semantics

Every request resolves to exactly one terminal outcome, readable via `GET /result/{request_id}`:

| Code | Meaning |
|------|---------|
| **202** | Accepted — still pending or queued (retry with `Retry-After`). |
| **200** | Success — presigned S3 output URL returned. |
| **429** | Account TPM / rate quota exceeded (Bedrock throttle, or ingress throttle). |
| **503** | Model serving capacity exceeded, or other backend error. |
| **504** | Request timed out or the queued item expired before it could be served. |
| **400** | Validation error (bad `model_id`, oversized input). |

## Deployment

### Prerequisites

- An AWS account you can deploy into (the stack creates API Gateway, WAF, Step Functions, Lambda,
  DynamoDB, EventBridge, S3, SQS, and KMS resources).
- AWS CLI installed and configured — verify with `aws sts get-caller-identity`. If you use AWS SSO
  and your session expired: `aws sso login --profile your-profile`.
- Bedrock model access enabled in your account and region for at least one model (Nova, Claude, or
  another supported model). The shaper calls Bedrock on your behalf.

| Tool | Version | Notes |
|------|---------|-------|
| Python | 3.10+ | CDK app and `scripts/` tooling; a virtualenv is created by `make setup`. |
| Node.js | 18+ | Required by the AWS CDK CLI. |
| AWS CDK CLI | **2.1139.0+** | `deploy.sh` enforces this minimum (`npm install -g aws-cdk@2.1139.0`). Required by the pinned `aws-cdk-lib` — see the note below. |
| `jq` | any | Parses CDK outputs into `config.env`. |

> **The CDK CLI minimum is not arbitrary — don't lower it.** `requirements.txt` pins
> `aws-cdk-lib==2.273.0`, which emits cloud-assembly schema 54, and only CDK CLI 2.1139.0+ can read
> schema 54. An older CLI passes a naive version check and synthesizes cleanly, then fails at deploy
> with `Cloud assembly schema version mismatch`. If you bump `aws-cdk-lib`, re-check
> `MIN_CDK_VERSION` in `deploy.sh` and this table.

If `npm install -g aws-cdk@2.1139.0` fails with `EACCES`, npm's prefix is root-owned (the default
for Homebrew and system Node installs). Rather than using `sudo`, install to a user-writable prefix:

```bash
npm install --prefix ~/.local/cdk-cli aws-cdk@2.1139.0
export PATH="$HOME/.local/cdk-cli/node_modules/.bin:$PATH"
```

Or skip the install entirely and run the CLI on demand with `npx aws-cdk@2.1139.0`.

### First-time setup

Bootstrap once per account + region, then run the one-shot setup. `make setup` creates the
virtualenv, installs dependencies, deploys the `SemaphoreRateLimiterStack`, and writes `config.env`
from the stack outputs (every later `make` command reads it). The stack defaults to `us-east-1`.

```bash
cdk bootstrap        # once per account + region
make setup           # venv + deps + deploy SemaphoreRateLimiterStack + write config.env
make deploy          # redeploy after a code change — regenerates config.env, preserves CONFIG records
```

To deploy with a named AWS profile, export it first — every `make` target and `deploy.sh`
inherit it:

```bash
export AWS_PROFILE=your-profile
```

### Tearing it down

```bash
make destroy         # delete the stack and remove the generated config.env (prompts for confirmation)
```

`make destroy` asks you to type `destroy` to confirm, then runs `cdk destroy` and deletes the
generated `config.env`. It removes the API Gateway and regional WAF web ACL, the Step Functions
state machine and Lambda functions, the DynamoDB single table (**including every model `CONFIG`
record**), the S3 output bucket and its contents (auto-emptied), and the SQS DLQ. The customer-managed
KMS key enters its pending-deletion window rather than disappearing immediately. Two free resources
are retained by design and reused if you redeploy: the API Gateway CloudWatch role and the
account-level API Gateway setting.

Because the stack creates billable resources that are easy to forget — a WAFv2 web ACL and a KMS
CMK in particular — run `make destroy` when you are done evaluating the sample.

### Configure a model, send traffic, inspect

The shaper reads a per-model `CONFIG` record from DynamoDB for that model's quota and burst/queue
split. A low `BURST_CAPACITY` forces requests to queue so you can watch the shaper work; drop it to
use model defaults. `MODEL` takes a short alias (`nova-2-lite`, `sonnet-5`, `opus-5`, `haiku-5-5`, …)
or a full Bedrock model ID.

```bash
# 1. create a model config (low burst → watch requests queue; omit BURST_CAPACITY for defaults)
make create-config MODEL=nova-2-lite RPM=10 BURST_CAPACITY=2

# 2. send 5 test requests against that same model (with the config above: ~2 immediate, ~3 queued)
make test MODEL=nova-2-lite

# 3. query table state first (what happened), then logs (why)
make inspect-config       MODEL=nova-2-lite
make inspect-queue-single MODEL=nova-2-lite
make inspect-consumption  MODEL=nova-2-lite
make logs-queue-recent

# 4. reset between runs — clears queue/consumption/locks, preserves CONFIG
make clean
```

> `make test` calls Bedrock for real — ensure the model behind your alias is enabled in your
> account/region, or requests fail at the Bedrock call and land in the DLQ. It defaults to
> `MODEL=nova-2-lite`; pass `MODEL=` to test a different alias, and note that the alias you pass
> must already have a `CONFIG` record from step 1.

Additional knobs (`RPM`, `TPM`, `COUNTER_SHARDS`, `BURST_FRACTION`, `QUEUE_FRACTION`, …) are
documented in the guide. All operations go through the [`Makefile`](Makefile) — run `make help` for
the full list. See [`docs/guide/configuration.md`](docs/guide/configuration.md) for every
model-config field and [`docs/guide/invoke-api.md`](docs/guide/invoke-api.md) for the `POST /invoke`
request/response contract.

### Visualize and replay a real demo

```bash
make demo                 # real three-arm run, summary in the terminal and tmp/
make demo MODEL=haiku-5-5 PROFILE=steep  # pick the model and the load shape
make demo-profiles        # list presets: default, ramp, steep, multi-spike, long
make demo-ui              # localhost launcher: pick model + profile, watch live
make demo-ui REPLAY=tmp/demo-live-XXXXXX.jsonl  # replay a saved run; no AWS
```

> The demo temporarily rewrites the chosen model's `CONFIG` to a 200k TPM ceiling and restores
> it when the run ends. `CONFIG` is account-wide: every shaper caller for that model gets the
> override while the demo runs, so don't run it against a stack serving real traffic.

`PROFILE` takes a preset or an inline spec of comma-separated phases: `D:N` is N requests over D
seconds, `D@Mx` is D seconds at M times the 1x rate: the 200k TPM ceiling's sustainable rate
for that model's per-request estimate: ~20 requests/min on the default Nova 2 Lite, whose output
counts 8x against quota, ~17/min on 10x-burndown Claude 5 models, and ~71/min on a 1x model such as
Nova Lite. `60@1x,15@6x,60@0.5x` is a minute at quota, a
15-second 6x spike, then a minute at half.

Profiles that would exceed the API's per-IP WAF limit are refused, since those requests would be
blocked at ingress rather than shaped. The stack default is 200 requests per 300 s per IP: it fits
`default` and `steep`, but refuses `ramp`, `multi-spike`, `long` and the inline example above. To
run those, deploy a demo/test stack with a looser per-IP limit:

```bash
WAF_IP_RATE_LIMIT=10000 WAF_IP_RATE_WINDOW_SEC=60 ./deploy.sh   # same variables work with make deploy
cdk deploy -c waf_ip_rate_limit=10000 -c waf_ip_rate_window_sec=60   # equivalent, CDK directly
```

> This loosens the only per-IP ingress guard on the API: demo/test stacks only. A later deploy
> without the variables puts the 200 / 300 s default back.

`scripts/demo.py --force` runs a profile past the WAF limit anyway (the tail is 403'd at ingress).
`scripts/demo.py --real-quota` runs the shaper arm alone against the model's real `CONFIG` and
Bedrock quota: no override, no direct arms.

When a run finishes, the viewer shows a summary: per arm, served/failed counts, total time
(first send to last request resolved), average/p50/p95/p99 latency of served requests from
their scheduled send, attempts and throttles, a served-over-time chart, a latency CDF, and the
same stats per load phase. The summary is written as Markdown and JSON beside the recording
(`tmp/demo-live-XXXXXX-summary.md`) for `make demo-ui`, or to `tmp/demo-summary-<timestamp>.md`
for `make demo`. The launcher writes each run's demo.py output to `tmp/demo-live-XXXXXX.log` and
shows its tail in the page when a run fails.

## When to use it

- Asynchronous or batch GenAI pipelines (summarization, enrichment, evaluation, offline generation)
  where a request can wait seconds-to-minutes for a response.
- Workloads that spike well above their steady-state Bedrock quota and currently lose requests to
  throttling.
- Cases needing deterministic, observable backpressure and a dead-letter path for permanently failed
  requests rather than best-effort client retries.

## When not to use it

- Interactive, latency-critical paths (chat UIs, low-latency inference) — queued requests can take
  materially longer than a direct call.
- Traffic that comfortably fits within quota, where a simple retry policy is sufficient.
- Workloads needing large responses today (see the output-token limitation below).

## Upgrading an existing stack

These changes apply on the next deploy with no flag set.

- Every function runs on arm64, and Bedrock Processor drops from 512 MB to 256 MB (the cheapest
  measured size with no latency or error regression).
  `-c lambda_architecture=x86_64 -c processor_memory_mb=512` restores the earlier sizing
  ([Lambda sizing](docs/guide/configuration.md#lambda-sizing-deploy-time-context)).
- The Bedrock read timeout is 280 s, up from botocore's 60 s, so a non-streaming call longer than a
  minute no longer fails. The stack sets it from Bedrock Processor's 300 s timeout
  (`BEDROCK_READ_TIMEOUT_SECONDS`).
- Bedrock Processor skips the Bedrock call when the request already has a terminal status, so a
  Lambda retry of the async event cannot spend tokens twice.
- The admission window query reads every page. Past 1 MB of consumption records it used to
  under-count and over-admit.
- `create_model_config.py` derives an output burndown of 8.0 for Nova 2 Lite, up from 1.0 (measured
  in Bedrock's `EstimatedTPMQuotaUsage` on the `global.` profile; the `us.` profile gets the same
  value unmeasured). It takes effect when a config is next written, for example by
  `make create-starter-configs`, and cuts admitted output-heavy throughput by up to 8x. Pass
  `--burndown 1` to keep the old value.
- The starter list adds Claude Sonnet 5.5 and Opus 5.5 on their `global.` profiles, so
  `make create-starter-configs` writes two more configs. Their TPM comes from your quota cache
  (`make refresh-quotas`) or `TPM=`; no quota value ships with the sample.
- `ENABLE_MANTLE=false make deploy` (or `-c enable_mantle=false`) now removes the
  `bedrock-mantle:CreateInference` grant. Before, the string `false` was read as true.

## Limitations and known constraints

- **Shaper, not a hard semaphore.** Admission is a strongly-consistent *read* over a sliding window
  of recent consumption, not an atomic counter, so concurrent reservations can each read the window
  before the others' writes land. **Bounded over-admission is accepted by design**; any drift ages
  out within the `LONG_WINDOW_SECONDS` horizon (default **15 s**), which is the self-healing
  correctness horizon. When over-admission does reach Bedrock and throttles, the throttle surfaces
  as a terminal `429` and is not retried.
- **Input size cap.** Inputs ride in the Step Functions state (hard 256 KB limit, roughly 64K-100K
  tokens), so 200K-token prompts are not supported. Responses go to S3 and are not affected.
- **Queued-request rate cap.** Each queued request costs one `DescribeExecution` call (soft quota,
  about 3,000/min per account and Region). Past it, queued requests fail: the throttle is terminal.
- **Output-token cap.** The processor enforces a per-request output-token cap from the model config;
  raise it there for longer responses.
- **429-vs-503 distinction is backend-dependent.** On the default `runtime`/Converse backend, account
  throttles map to `429` and serving-capacity / other failures map to `503`. On the `mantle` backend,
  both upstream `429` and `503` are currently folded into a terminal `429` — a serving-capacity `503`
  is not distinguished from an account-quota `429` on that path.
- **Per-tenant WAF rate limit trusts a client-supplied header.** The per-tenant rate rule keys on the
  `X-Tenant-ID` request header, which the caller sets. It is not cryptographically bound to the SigV4
  principal, so a caller can evade per-tenant limiting by omitting or spoofing the header (the per-IP
  fallback rule still applies). This is a documented limitation of the reference implementation.
- **Content safety is the caller's responsibility.** The shaper is a transport / rate-limiting
  layer; it does not inspect, filter, or moderate prompt or response content. Apply Amazon Bedrock
  Guardrails and your own responsible-AI controls in the calling application.
- **Reference implementation, not production.** This stack is demo/load-test grade. Several security
  postures are intentionally relaxed for an internal prototype (documented in the cdk-nag
  suppressions) and should be hardened before any production promotion — see
  [`docs/solution/production-hardening.md`](docs/solution/production-hardening.md).

## Repository layout

| Path | Contents |
|------|----------|
| `infrastructure/` | CDK stack (`semaphore_stack.py`), Lambda handlers, and the shared Lambda layer. |
| `scripts/` | Test and utility scripts, all invoked via `make` (load tests, soak tests, config, inspection). |
| `docs/` | Documentation, split by audience — see [`docs/README.md`](docs/README.md). |
| `docs/guide/` | Task references complementing the Quick start: configuration reference, invoke-API contract, regional/partition notes. |
| `docs/solution/` | How the shaper works: architecture, runbook, cost model, ADRs, design notes. |
| `docs/testing/` | Testing: unit, simulation, and load tests — methodology and authoritative results. |
| `architecture/` | Architecture diagram — `.drawio` source plus PNG/SVG renders (`traffic-shaper-architecture-v2.*`). |
| `reports/` | Generated charts and soak-test result files. |
| `Makefile` | Developer workflow entry point (`make help`). |
| `config.env.template` | Configuration template; `config.env` is generated by `deploy.sh` and gitignored. |

## Documentation

Start at the **[documentation index](docs/README.md)**. Highlights:

- [Configuration reference](docs/guide/configuration.md) — every model-config field and alias.
- [Architecture](docs/solution/architecture.md) — how it works, end to end.
- [Operator runbook](docs/solution/runbook.md) — alarm response, latency SLAs, DLQ consumer.
- [Cost model](docs/solution/cost-model.md) — infrastructure cost analysis.
- [Testing campaign](docs/testing/README.md) — load-test methodology and results.

## Testing

Load and soak tests are driven through `make` (`make test-budget-manager`, `make test-direct-bedrock`,
`make soak-test`, `make test-multi-model`). The methodology, results, and the rules
for interpreting success rates live in [`docs/testing/`](docs/testing/README.md) — read that
index before quoting any number.

### Results: shaper vs. unshaped baseline under real overload

These results come from an earlier test campaign on a pre-December 2026 build. Its raw data isn't
in this repository, and it hasn't been re-run against the current per-request dispatch gates. Each
model was driven 3 to 6× past its real Bedrock TPM quota as a concurrent large-input burst (unique
prompts). The identical offered load was then replayed through the shaper at a queue-only cap
(0% burst / 85% queue / 15% buffer). A throttled (429) request is rejected before inference, so it
contributes zero tokens to effective TPM.

| Model (TPM quota) | Throttling: baseline → shaper | Latency p50: baseline → shaper | Result |
|---|---|---|---|
| ~1M (small) | 13 to 16% → 27 to 43% | ~1s → ~2 to 3 min | Worse in that build; not re-tested on current code |
| 2M | 42% → 8% | ~4s → ~2.5 min | Mostly removed |
| 4M | 28 to 68% → 0 to 2% | ~1s → ~2.5 min | Removed |
| 5 to 6M | 54 to 60% → 3 to 7% | ~1s → ~2.5 min | Removed or mostly removed |
| 20M (×3 models) | 43 to 66% → 0 to 7% | ~1s → ~2.4 min | Removed |
| 30M (largest) | 38% → 0% | ~6s → ~2.5 min | Removed |

From ~2M upward, the shaper cut throttling from as much as ~68% of requests to 0 to 8%, and the
would-be 429s completed instead. At ~1M it did worse than no shaper, and that case hasn't been
re-run. Latency is the price everywhere: shaped requests waited minutes in the queue instead of
failing at once.

### Caveats

- **Latency is the cost.** Queued requests wait instead of failing. In November 2026 runs on
  Claude Sonnet 5 at 2× quota for 90 s, shaper p50 was 72 s and p95 127 s. At 4× quota, p50 was
  about 130 s. Wait time grows with the size and length of the burst.
- **Small quotas are the least-tested case.** The drainer reads up to `queue_batch_size` items
  (default 10) per query. It sends each item only after it passes the RPM and token gates over
  2 s and 60 s windows. With `queue_target_tpm` set, it also spaces sends evenly. Without it,
  sends can still cluster inside each 2 s window. Test at your model's real quota before you rely
  on the shaper at small quotas, and set `queue_target_tpm` to space dispatches evenly.
- **Prompt caching changes what quota counts.** Bedrock charges quota as
  `InputTokenCount + CacheWriteInputTokenCount + OutputTokenCount × burndown`. Cache-read tokens
  don't count
  ([how tokens are counted](https://docs.aws.amazon.com/bedrock/latest/userguide/quotas-token-burndown.html)).
  Converse reports each class separately (`inputTokens`, `cacheWriteInputTokens`,
  `cacheReadInputTokens`, `outputTokens`), and `inputTokens` excludes cache reads. To measure
  quota use, add `inputTokens + cacheWriteInputTokens + outputTokens × burndown`, or read the
  CloudWatch `EstimatedTPMQuotaUsage` metric. The shaper reads only `inputTokens` and
  `outputTokens` and sends no cache controls. Claude caches only when a request carries a
  `cachePoint` or `cache_control`, so Claude traffic through the shaper isn't cached. Nova reuses
  prefixes implicitly, but that reuse is reported and billed as ordinary input. Use unique prompts
  in direct (unshaped) load tests so cache hits don't lower the measured load.
- **"Effective TPM" here is served-token volume, not a rate.** Baseline bursts ran under a
  minute, and the shaper drains over minutes. Higher shaper throughput means more completed
  requests, not a higher instantaneous rate. The shaper paces at or under its queue cap, 0.85×
  quota by default. November 2026 runs on Claude Sonnet 5 peaked at 0.78 to 0.84× quota.
- **This is a rate shaper, not a capacity multiplier.** It can't exceed the real quota. It only
  stops you losing requests to 429s below it.

## Disclaimer

This is sample code — not thoroughly tested, secured, or optimized for production use.

Portions of this solution — code, tests, and documentation — were developed with the assistance of
generative AI (AI-assisted coding). All content has been human-reviewed, but you should independently
review, test, and validate it before any use.

## Contributing and license

Contribution guidelines: [`CONTRIBUTING.md`](CONTRIBUTING.md). Security policy and vulnerability
reporting: [`SECURITY.md`](SECURITY.md). Licensed under **MIT-0 (MIT No Attribution)** — see
[`LICENSE`](LICENSE).
