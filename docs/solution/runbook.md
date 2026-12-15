# Bedrock Traffic Shaper: Operator Runbook

**Stack:** SemaphoreRateLimiterStack
**Dashboard:** `BedrockTrafficShaper` (the URL for your Region is `DASHBOARD_URL` in `config.env`)
**Region:** us-east-1 by default

---

## Quick Debug Sequence

Query the table before you check logs. Table state tells you what happened; logs tell you why.

```bash
make inspect-queue-single    # Queued items waiting to be processed
make inspect-consumption     # Burst capacity consumption records
make inspect-config          # Model configuration (burst_capacity, RPM, etc.)
make logs-errors             # Errors in Budget Manager and Queue Processor logs
```

All `inspect-*` commands accept `MODEL=<alias or model id>` (default `nova-2-lite`), e.g. `make inspect-queue-single MODEL=nova-2-lite`.

---

## Inspection & Log Commands

The CloudWatch dashboard URL is in `config.env` as `DASHBOARD_URL`.

**Inspect table state:**

| Command | Shows |
|---------|-------|
| `make inspect-config` | Model `CONFIG` record (quota, capacity split, windows) |
| `make inspect-queue-single` | Queued items waiting to be processed (and any LOCK records) |
| `make inspect-consumption` | Burst-capacity consumption records |
| `make inspect-queue-capacity` | Queue-capacity consumption records |
| `make inspect-tpm-consumption` | Token (TPM) consumption in the consumption records |
| `make inspect-dlq` | Up to 10 DLQ messages, non-destructive (0 visibility timeout) |

**Read logs:**

| Command | Shows |
|---------|-------|
| `make logs-recent` | Last 10 min across Budget Manager + Queue Processor |
| `make logs-budget-recent` | Budget Manager, last 10 min |
| `make logs-queue-recent` | Queue Processor, last 10 min |
| `make logs-bedrock-recent` | Bedrock Processor, last 10 min |
| `make logs-errors` | Errors in Budget Manager and Queue Processor logs, last 30 min. Bedrock Processor is not included; use `make logs-bedrock-recent`. |

**Stream logs live (follow mode):** `make tail-budget`, `make tail-queue`, `make tail-bedrock`.

> The `logs-*` and `tail-*` commands read `config.env` for log group names, so they only work after a successful `make setup`.

---

## Alarm Response Procedures

### DLQ Alarm: `BedrockShaper-DLQ-NotEmpty`

**Severity:** P1. A request failed permanently and was sent to the dead-letter queue.

**Symptoms:** DLQ Depth widget shows messages > 0.

Terminal failures, both `throttled`/429 and `error`/503, go to the DLQ.

**Actions:**
1. Check DLQ contents (non-destructive, 0 visibility timeout): `make inspect-dlq` (or `aws sqs receive-message --queue-url $DLQ_URL --max-number-of-messages 10`)
2. Read the message body: `request_id`, `model_id`, `error_type`, `error_message`, `execution_arn`, `correlation_id`, `timestamp`. Records from the Bedrock Processor async on-failure destination (an event Lambda throttled or could not retry) use Lambda's own record format instead.
3. Search Bedrock Processor logs for the `request_id`: `make logs-bedrock-recent` or `make tail-bedrock`
4. Common causes:
   - `ThrottlingException`: Bedrock throttled despite pacing. Check that the CONFIG `tpm_limit` and `queue_target_tpm` match the account's real quota (`make refresh-quotas`, then `make create-config`)
   - `ValidationException`: malformed payload. Check the original request content
   - `ModelTimeoutException`: Bedrock took too long. Check model health in AWS console
5. DLQ messages expire after the queue's 14-day retention period. Keep them until each failure is understood; they are the only record of the original request.

### Queue backlog growing (no alarm)

There is no queue-depth alarm. Watch the **Derived Queue Depth** and **Processing Rate** widgets.

**Symptoms:** Derived Queue Depth growing steadily. Processing Rate flat or zero.

**Actions:**
1. Check if Queue Processor is running: `make inspect-queue-single` and look for LOCK records
2. Check Queue Processor logs: `make tail-queue`
3. Common causes:
   - **Lock held by a crashed processor:** no action needed. The lock expires 120 s after its last heartbeat, and the next trigger takes it over.
   - **Bedrock throttling:** Processing Rate is low because Bedrock is rejecting calls. Check Bedrock Processor logs for ThrottlingException
   - **EventBridge not triggering:** check that `QueueProcessorRule` (event pattern `QueueProcessingRequired`) is enabled
4. To restart the drain, send one request for that model (an enqueue emits `QueueProcessingRequired`), or put that event with `aws events put-events` (source `budget-manager`, detail `{"model_id": "<model_id>"}`).

Do not use `make clean` to clear a lock. It deletes every item except CONFIG rows: queued requests, consumption records and request status. The held executions then time out at 65 minutes. Use it only on an idle test stack.

### Lambda Error Rate Alarm: `BedrockShaper-LambdaErrorRate`

**Severity:** P2. One or more Lambda functions are failing.

**Symptoms:** Lambda Errors widget shows non-zero for specific function(s).

**Actions:**
1. Identify which Lambda: check the Lambda Errors widget, where each function is a separate line
2. Check logs for that function:
   - Budget Manager: `make tail-budget`
   - Queue Processor: `make tail-queue`
   - Bedrock Processor: `make tail-bedrock`
3. Common causes by function:
   - **Budget Manager:** DynamoDB throttling or errors on the window Query or the consumption `PutItem`. Check `make inspect-consumption`
   - **Queue Processor:** Lock contention, Bedrock Processor invoke failure. Check for `TooManyRequestsException` in logs
   - **Bedrock Processor:** Model errors, payload issues, SFN callback failures. Check DLQ for details
4. If errors are transient (< 1%), monitor for self-resolution. If persistent, check AWS Health Dashboard for service issues

### Circuit Breaker Alarm: `BedrockShaper-CircuitBreakerTripped`

**Severity:** P1. Queue Processor stopped processing because Bedrock is consistently failing.

**Symptoms:** CircuitBreakerTripped in alarm status. Processing Rate drops to 0. Queue Depth growing.

**Actions:**
1. Check Bedrock service health: AWS Health Dashboard + Bedrock console for the model
2. Check Bedrock Processor logs for error pattern: `make logs-errors`
3. Common causes:
   - **Bedrock outage:** Model unavailable. Wait for AWS to resolve, then queue will auto-drain on next processor invocation
   - **IAM permission revoked:** Bedrock Processor's role lost `bedrock:InvokeModel`
   - **Model deprecated:** Model ID no longer valid. Update model config
4. After the root cause is resolved, the drain resumes on the next `QueueProcessingRequired` event
5. To resume now, send one request for that model, or put a `QueueProcessingRequired` event (see the queue backlog procedure above)
6. To temporarily disable circuit breaker during investigation:
   ```bash
   aws dynamodb update-item --table-name semaphore-single-table \
     --key '{"pk":{"S":"MODEL#<model_id>"},"sk":{"S":"CONFIG"}}' \
     --update-expression "SET circuit_breaker_disabled = :v" \
     --expression-attribute-values '{":v":{"BOOL":true}}'
   ```
   **Remember to re-enable after investigation** (set to `false`).

### SFN Failures Alarm: `BedrockShaper-SfnFailures`

**Severity:** P2. Step Functions executions are failing, not timing out.

**Symptoms:** SFN Failed widget shows non-zero.

**Actions:**
1. Open Step Functions console: check recent failed executions
2. Look at execution input/output. The error is in the task state
3. Common causes:
   - **Budget Manager Lambda error:** The Lambda itself crashed (OOM, timeout, unhandled exception)
   - **Validation reject:** Budget Manager fails the task with `InputValidationError` (400), for example an oversized prompt or `max_tokens` above the model limit
   - **IAM permission issue:** Lambda can't call `SendTaskSuccess`/`SendTaskFailure`
4. Cross-reference with Lambda Errors widget to see if the root cause is a Lambda failure

---

## What to watch

| Metric | Expected | Investigate when |
|--------|----------|------------------|
| Processing Rate | Matches the incoming request rate | Drops to 0 while the queue has items |
| Lambda Errors | 0 | Any non-zero sustained > 1 minute |
| SFN Failed | 0 | Any non-zero |
| SFN TimedOut | 0 | > 0: a backlog the drain never reached, or a lost dequeue |
| DLQ Depth | 0 | Any non-zero |
| Circuit Breaker | Not tripped | Any trip event |

Bedrock latency depends on the model and the prompt; compare against your own baseline.

---

## Querying Throttle & Admission-Source Metrics

The Bedrock Processor emits per-request EMF counters dimensioned by **admission
source** (`immediate` for the burst gate, `queued` for the queue drain), so you can answer
"how many requests went through immediately vs queued?" and "which path produced the
throttles?" directly from CloudWatch, without walking log streams. See the dashboard's
**Requests by Source** and **Throttles by Source** widgets, or query the CLI directly.

**Metrics** (namespace `BedrockShaper`, dimensions `ServiceName=TrafficShaper`, `model_id`, `source`):

| Metric | Meaning |
|--------|---------|
| `RequestsProcessed` | count=1 per request the processor handled (both success + throttle) |
| `BedrockThrottles` | count=1 only when Bedrock throttled that request |

`source` is exactly one of `immediate` or `queued`. Throttle-rate-by-source =
`BedrockThrottles / RequestsProcessed` for that source.

```bash
# Requests + throttles by source for a model over a run window (adjust --start-time/--end-time).
# Repeat with source=queued. Use a wide --period to get a single window total.
MODEL=us.amazon.nova-2-lite-v1:0
for METRIC in RequestsProcessed BedrockThrottles; do
  for SRC in immediate queued; do
    echo -n "$METRIC source=$SRC: "
    aws cloudwatch get-metric-statistics --namespace BedrockShaper --metric-name $METRIC \
      --dimensions Name=ServiceName,Value=TrafficShaper Name=model_id,Value=$MODEL Name=source,Value=$SRC \
      --start-time 2026-07-15T19:48:00Z --end-time 2026-07-15T20:05:00Z \
      --period 3600 --statistics Sum --region us-east-1 \
      --query 'Datapoints[].Sum' --output text
  done
done
```

**Cross-check for trust:** the sum of `BedrockThrottles` across both sources should equal
the independent `AWS/Bedrock InvocationThrottles` metric for the same model + window
(verified exact match, 2026-07-15). If they diverge, suspect a window boundary or a
missing `source` value before a silent metric.

```bash
aws cloudwatch get-metric-statistics --namespace AWS/Bedrock --metric-name InvocationThrottles \
  --dimensions Name=ModelId,Value=$MODEL \
  --start-time 2026-07-15T19:48:00Z --end-time 2026-07-15T20:05:00Z \
  --period 3600 --statistics Sum --region us-east-1 --query 'Datapoints[].Sum' --output text
```

> **Note:** these metrics reflect only the shaper's own processor path. Direct-Bedrock
> comparison-arm traffic never touches the processor, so it does not appear here. Use
> `AWS/Bedrock InvocationThrottles` for that. The `source` dimension only exists for runs
> **after** the metric was added (deployed 2026-07-15).

### Queue drain diagnosis (did it exceed one 13-min window? did the self-reschedule fire?)

The queue processor is capped at `MAX_RUNTIME` (13 min) per invocation. When it exits with a
full-batch backlog it emits a `QueueProcessingRequired` EventBridge event to wake a successor
(logged as `Backlog remains — rescheduling drain` + `Re-triggered queue processor`). To confirm
a drain completed and whether it needed successor invocations:

```bash
source config.env
aws logs filter-log-events --log-group-name "$QUEUE_PROCESSOR_LOG_GROUP" --region us-east-1 \
  --start-time $(python3 -c "import datetime;print(int(datetime.datetime(2026,7,15,19,48,0,tzinfo=datetime.timezone.utc).timestamp()*1000))") \
  --filter-pattern '?"Acquired processor lock" ?"Queue processing complete" ?"rescheduling drain" ?"Re-triggered queue"' \
  --query 'events[*].message' --output text
```

- **Multiple `Acquired processor lock` + `rescheduling drain` emits** = the drain spanned more
  than one invocation and the EventBridge self-reschedule (successor hand-off) worked.
- **Total drain wall time** = first `Acquired` → last `Queue processing complete`. If it exceeds
  13 min, at least one successor was required. Confirm a matching `rescheduling drain` emit exists,
  else the backlog would have stranded (the pre-fix failure mode: 4,979 `ExecutionsTimedOut`).
- **`ExecutionTimedOut` (SFN) should be 0.** Any non-zero at exactly 65 min = a stranded backlog the
  drain never reached.

---

## Observed Failure Modes (from Soak Testing)

### Bedrock Transient Failure Burst
**Observed:** Phase 8 soak test, ~17-18 minutes into 1-hour run at 70 RPM.
**Pattern:** 42 `BedrockInvocationError` failures in ~1 minute, then zero failures for remaining 42 minutes.
**Signature:** DLQ depth jumps suddenly, then stabilizes. Queue depth stays low. RPM pacing continues normally.
**Impact:** 1.1% failure rate over the full hour. All failures correctly captured in DLQ.
**Action:** No intervention needed; the system recovers on its own. Check DLQ messages for the error pattern. If the failures continue, expect the circuit breaker to trip (3 consecutive full-chunk failures). See circuit breaker alarm procedure above.

### Rate Limiter Catch-Up Burst (Test Script Only)
**Observed:** Phase 8 soak test, at ~4.3m and ~59.3m.
**Pattern:** Test script's timer-based rate limiter falls behind during checkpoint calculation, then catches up by sending a burst of ~200 requests in < 1 minute.
**Signature:** Sudden spike in incoming requests, queue depth spikes, then drains normally.
**Impact:** All requests were admitted and processed. Not a system issue; this is a test harness artifact. Fixed in `soak_test.py` (schedule reset when > 2 intervals behind).

---

## Latency (expected response times)

Requests take one of two paths. Set client timeouts for the queue path, not the burst path.

Queue-path latency depends on how far over quota the traffic is and for how long. In a
2026-11 run on Sonnet 5 at 2× quota for 90 s (5 repetitions), shaped requests had p50 72 s and
p95 127 s. A request that is admitted immediately takes about as long as the Bedrock call.

**Queue path latency depends on:**
- Queue depth at admission (more items ahead means a longer wait)
- `queue_target_tpm` and the TPM regeneration rate (the drain pace)
- Bedrock model latency

**Caller guidance:**
- Set client timeouts to at least the 65-minute execution timeout
- Treat the queue path as async: poll `GET /result/{request_id}` until it returns non-202
- If queue latency is too high for a workload, that workload needs more quota; the shaper cannot exceed it

---

## DLQ Consumer Guidance

### Message Format

Each DLQ message body contains:

```json
{
  "request_id": "load_test_42",
  "model_id": "us.amazon.nova-2-lite-v1:0",
  "error_type": "BedrockInvocationError",
  "error_message": "Bedrock returned error: ThrottlingException",
  "timestamp": "2026-03-15T19:06:56+0000",
  "execution_arn": "<execution ARN>",
  "correlation_id": "abc-123-def"
}
```

### Error Classification

`error_type` is `BedrockInvocationError` (Bedrock returned an error), `MissingPayloadError`, or
the name of an unexpected exception. The Bedrock error name is in `error_message`:

| `error_message` contains | Retryable? | Action |
|--------------------------|-----------|--------|
| `ThrottlingException` | Yes | Re-submit after a backoff. |
| `ModelTimeoutException` | Yes | Re-submit with the same payload. |
| `ValidationException` | No | Payload is malformed. Fix the request before retrying. |
| `AccessDeniedException` | No | IAM or model access issue. Check the Bedrock Processor role and model access. |

Validation rejects (oversized prompt, `max_tokens` above the limit) return `400` at `/result` and
do not reach the DLQ.

### Recommended Consumer Pattern

1. **Lambda DLQ consumer** triggered by SQS event source mapping
2. Parse message body, classify error type
3. For retryable errors: re-submit to Step Functions state machine (with backoff)
4. For permanent errors: alert owner + log to observability platform
5. Delete message from DLQ after processing

**Important:** The SQS visibility timeout should be longer than your consumer Lambda timeout to prevent double-processing.

---

## Success Metrics Definition

### System Reliability vs End-to-End Success

The Traffic Shaper has two distinct success metrics:

| Metric | Definition | Target | What Counts Against It |
|--------|-----------|--------|----------------------|
| **System reliability** | Requests correctly admitted, routed, and processed by the Traffic Shaper infrastructure | >= 99.99% | Dropped requests, orphaned state, admission gate errors, queue processing failures, SFN infrastructure failures |
| **End-to-end success** | Requests that return a successful Bedrock response to the caller | Varies by model | Everything above + Bedrock throttling, model errors, service outages |

**Key principle:** We gate production readiness on *system reliability* (what we control), not *end-to-end success* (which is bounded by Bedrock's availability).

A Bedrock transient causing 45 DLQ messages in a 4,200-request soak test is correct system behavior. The shaper's job is to capture, trace and surface those failures; it can't prevent them.

**Observed baselines:**
- System reliability: 100% across all tests (0 dropped requests, 0 orphaned state)
- End-to-end success: 98.9% in 1-hour soak (45 Bedrock transients out of 4,200 requests)

---

## Key Configuration

| Parameter | Location | Impact |
|-----------|----------|--------|
| `burst_capacity` | DDB CONFIG record | `> 0` enables the immediate path; `<= 0` sends all traffic to the queue |
| `queue_target_tpm` | DDB CONFIG record | Drain pace in tokens per minute |
| `max_tokens_per_request` | DDB CONFIG record | Max output tokens per request (default 4096) |
| `circuit_breaker_disabled` | DDB CONFIG record | Set `true` to bypass 3-failure circuit breaker |
| Reserved concurrency | CDK context `budget_manager_reserved_concurrency`, `bedrock_processor_reserved_concurrency` | Default unreserved |
| Lambda sizing | CDK context, see [configuration.md](../guide/configuration.md) "Lambda sizing" | arm64; Bedrock Processor 256 MB, Queue Processor 512 MB, Budget Manager 1024 MB |
| SFN timeout | CDK stack (65 min) | Max time for request lifecycle |

**To update model config:** `make create-config MODEL=<alias> BURST_CAPACITY=<N>`

**`make clean`** deletes every item except CONFIG rows, including queued requests, consumption and status records. Executions waiting on a deleted queue item time out at 65 minutes. Use it only on an idle test stack.
