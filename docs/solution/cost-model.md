# Bedrock Traffic Shaper: Cost Model

**Status:** rebuilt 2026-12-15 from a live measurement and us-east-1 list prices. It replaces the
2026-03 model, which priced a retired admission gate, 128 MB x86 Lambdas and five state
transitions per execution.

All figures are shaper infrastructure only, in US dollars per million requests. Bedrock token
charges are excluded; they depend on the model and the prompt and usually dominate.

---

## Measured cost

Measured on 2026-12-08 on a test stack in us-east-1: 100 Nova 2 Lite requests per run, started
with `StartExecution` directly, priced from that window's CloudWatch usage. Default configs are
queue-only, so every request took the queue path.

| Build | $ per million requests |
|-------|------------------------|
| 1.1.0 sizing (arm64, Bedrock Processor 256 MB) | $71.77 |
| 1.2.0 | $66.13 |

The gap is mostly cold starts: the 1.1.0 run paid $1.53/M of Lambda INIT and the 1.2.0 run ran
warm. The 1.2.0 window also caught only 44 of 100 Bedrock Processor reports, so its duration line
is low. 100 requests is a small sample.

The runs did not go through API Gateway, so neither figure includes API Gateway, WAF or
`GET /result` polling. Add them from the model below.

---

## Per-request model

### Assumptions

- **Path:** queue-only (the default `0 / 0.85 / 0.15` split), so each request is enqueued,
  dequeued by Queue Processor and sent to Bedrock Processor.
- **Step Functions:** the state machine is `ReserveBudget` → `Success`, so 2 billed state
  transitions per execution. A Lambda-throttle retry of `ReserveBudget` adds one.
- **Lambda sizing (stack defaults, all arm64):** Budget Manager 1024 MB, Bedrock Processor
  256 MB, Queue Processor 512 MB, Finalizer, Outcome Stream and Result 256 MB.
- **Bedrock Processor duration** is the Bedrock call plus a little overhead. The measured run
  averaged 1.14 s on Nova 2 Lite with short prompts.
- **One response object** is written to S3 per successful request.
- **No polling** of `GET /result` (priced separately below).

### Prices (us-east-1 list)

| Service | Unit | Price |
|---------|------|-------|
| Step Functions Standard | State transition | $0.000025 |
| Lambda | Request | $0.20 / million |
| Lambda (arm64) | GB-second | $0.0000133334 |
| DynamoDB on-demand | Write request unit | $0.625 / million |
| DynamoDB on-demand | Read request unit | $0.125 / million |
| API Gateway REST | Request | $3.50 / million |
| WAF | Request | $0.60 / million |
| WAF | Web ACL / rule | $5.00 / month, $1.00 / rule / month |
| S3 Standard | PUT | $0.005 / 1,000 |
| CloudWatch Logs | Ingest | $0.50 / GB |
| X-Ray | Trace stored | $5.00 / million |
| EventBridge | Custom event | $1.00 / million |

### Line items, Nova 2 Lite, queue path

Usage per request comes from the 2026-12-08 1.1.0 run unless marked.

| Line item | Arithmetic | $/M |
|-----------|------------|-----|
| Step Functions | 2 transitions × $0.000025 × 1M | 50.00 |
| S3 PUT | 1 object × $0.005 / 1,000 × 1M | 5.00 |
| CloudWatch Logs | about 9.2 KB of logs per request × $0.50 / GB | 4.58 |
| Bedrock Processor GB-s | 1.14 s × 0.25 GB × $0.0000133334 × 1M | 3.82 |
| API Gateway REST (not in the run) | 1 request × $3.50 / M | 3.50 |
| DynamoDB writes | 4.1 WRU × $0.625 / M | 2.57 |
| Budget Manager GB-s | 0.139 s × 1 GB × $0.0000133334 × 1M | 1.85 |
| Lambda INIT (cold starts) | 0.115 GB-s × $0.0000133334 × 1M | 1.53 |
| DynamoDB reads | 6.1 RRU × $0.125 / M | 0.76 |
| Lambda requests | 3.37 invocations × $0.20 / M | 0.67 |
| WAF requests (not in the run) | 1 request × $0.60 / M | 0.60 |
| X-Ray traces | 0.12 traces stored × $5.00 / M | 0.60 |
| Queue Processor GB-s | 0.2 invocations × 0.27 s × 0.5 GB × $0.0000133334 × 1M | 0.36 |
| EventBridge (bound) | at most 0.2 events (one per drainer start) × $1.00 / M | 0.20 |
| **Total** | | **76.04** |

Check against the measurement: $71.77 measured + $3.50 API Gateway + $0.60 WAF = $75.87, and the
EventBridge bound accounts for the rest.

### What moves the number

- **Model latency.** Bedrock Processor waits on Bedrock, so its cost is
  0.25 GB × $0.0000133334 × 1M = **$3.33 per million requests per second of latency**. A model
  that averages 12.7 s (Sonnet 5 in an October 2026 burst) adds about $42/M.
- **Polling.** Each `GET /result` call costs about $4.36 per million polls (API Gateway $3.50,
  WAF $0.60, Lambda request $0.20, one eventually consistent read $0.06) plus Result Lambda
  duration and logs, which were not measured. A client that polls every 2 s (the `Retry-After`
  value) while a request waits 60 s makes about 30 polls, which adds about $130/M.
- **Immediate path.** A config with a burst lane skips the enqueue, dequeue and Queue Processor
  for admitted requests. That path was not measured.
- **Step Functions** stays the largest fixed line at $50/M.

### Monthly examples

At the modeled $76.04/M plus $8/month of fixed cost (WAF web ACL and two rules $7, KMS key $1):

| Sustained rate | Requests / month (30 days) | Monthly cost |
|----------------|----------------------------|--------------|
| 100 RPM | 100 × 43,200 = 4.32M | 4.32 × $76.04 + $8 = about $336 |
| 1,000 RPM | 1,000 × 43,200 = 43.2M | 43.2 × $76.04 + $8 = about $3,293 |

---

## What's excluded

- **Bedrock tokens.**
- **KMS requests.** The table, bucket, queue, log groups and Lambda environment share one
  customer-managed key; the bucket uses an S3 Bucket Key. Request volume was not measured.
- **CloudWatch custom metrics, alarms and the dashboard.** The number of custom metrics grows with
  the number of configured models.
- **DynamoDB storage, SQS DLQ and data transfer.** Small with TTL cleanup and few failures.
- **Free tier.**

---

## Cost levers

1. **Step Functions Express** costs $1.00 per million requests plus duration, but Express does not
   support `.waitForTaskToken`, so it needs a different design.
2. **DynamoDB provisioned capacity** ($0.00065 per WCU-hour) can be cheaper at steady, predictable
   load. Model it against your own traffic.
3. **Bedrock Processor memory.** It already defaults to 256 MB on arm64; 128 MB failed memory
   headroom in testing.
