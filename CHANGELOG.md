# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.2.1] - 2026-12-15

### Fixed

- `-c enable_mantle=false` (and `ENABLE_MANTLE=false make deploy`) now removes the
  `bedrock-mantle:CreateInference` grant. The string `false` used to be read as true.
- `create_model_config.py` derives the model-card burndown for Claude Fable 5 (5x, was 10x) and
  Claude Mythos 5.x (2.5x, was 10x) on the runtime backend.
- The `inspect-*` make targets default to `nova-2-lite`. The old default, `opus`, is not an alias
  and found no config.
- `make create-config` no longer passes `--counter-shards` or `--max-burst-multiplier`, which the
  script does not accept.

### Removed

- The Claude Sonnet 5.5 and Opus 5.5 TPM values in `DOCUMENTED_QUOTA_DEFAULTS`. They were one
  account's quotas. Their TPM now comes from your quota cache (`make refresh-quotas`) or `TPM=`.
- `make set-capacity`, `make get-capacity` and `scripts/update_burst_capacity.py`. They wrote a
  Lambda environment variable that nothing reads. Rerun `make create-config` with
  `BURST_CAPACITY=<n>` instead.

### Documentation

- Corrected the README results caveats, the runbook, the cost model (rebuilt from a live
  measurement of about $66 to $72 per million requests), the configuration and invoke API guides,
  the testing results, `SECURITY.md` and `CONTRIBUTING.md` against the code.
- Marked the ADRs, design notes and the 2026-03 hardening plan with their current status.
- `make clean` warns that it deletes queued requests and status records.

## [1.2.0] - 2026-12-15

### Changed

- `create_model_config.py` derives an output burndown of 8.0 for Nova 2 Lite, up from 1.0. On the
  `global.` profile Bedrock's `EstimatedTPMQuotaUsage` counts output at 8x and the throttler
  enforces it; the `us.` profile gets the same value unmeasured. It applies when a config is next
  written (for example by `make create-starter-configs`) and cuts admitted output-heavy throughput
  by up to 8x. `--burndown 1` keeps the old value.
- The starter list adds Claude Sonnet 5.5 and Opus 5.5 on their `global.` profiles, so
  `make create-starter-configs` writes two more configs. Both have documented TPM defaults that
  apply only when the quota cache has no entry for that exact profile.
- `burst_benchmark.py` and `throttle_benchmark.py` default to Claude Sonnet 5.5 and Opus 5.5 on
  global cross-Region inference (`global-sonnet-5-5`, `global-opus-5-5`). The throttle benchmark
  now covers only these two models; `burst_benchmark.py --models all` still runs every configured
  model.
- The README and invoke API guide state the input size cap in tokens and document the
  `DescribeExecution` rate cap on queued requests.

### Added

- `create_model_config.py --burndown` overrides the derived output burndown rate.
- `burst_benchmark.py --input-tokens` and `--bytes-per-token` size the benchmark prompt.

### Dependencies

- boto3 1.44.20, pytest 9.2.0, pytest-asyncio 1.5.0, moto 5.2.7 and mypy 2.4.1.
- `requirements.lock` is regenerated. It had fallen behind `requirements.txt`, so CI installed
  older versions than the pins stated, and the refresh clears the advisories against the old lock
  (black GHSA-cg8m-r9f2-5wm2, certifi GHSA-6q48-6c7w-9gw2, werkzeug GHSA-g6x2-hccm-hh4m).
- Held back: aws-cdk-lib stays at 2.273.0 (2.274.0 and later need CDK CLI 2.1145.0 or later),
  cryptography at 50.0.2, and hypothesis and black at their current pins (newer releases need
  Python 3.11).
- SHA-pinned GitHub Actions: dependency-review-action 5.0.1, setup-python 7.1.0, setup-node 7.1.0,
  scorecard-action 2.5.0 and codeql-action/upload-sarif 4.39.3.

## [1.1.0] - 2026-12-15

### Changed

- Every Lambda function now defaults to arm64 (`x86_64` stays selectable), the shared layer
  declares both architectures, and Bedrock Processor defaults to 256 MB (down from 512 MB).
  Measured all-in shaper cost per million requests fell 26% on Nova 2 Lite and 32% on Claude
  Haiku 4.5 with no latency or error regression. This changes the template on the next deploy;
  `-c lambda_architecture=x86_64 -c processor_memory_mb=512` restores the earlier sizing.
  See "Upgrading an existing stack" in the README.
- Model configuration is derived from the live Bedrock quota cache. `MODEL_MAP` no longer gates
  which models get quotas, the hardcoded TPM/RPM fallbacks are gone, and a missing cache entry
  is an error instead of a silent guess.
- The quota cache resolves its Region from the deployed stack (`config.env`) rather than the CLI
  default.
- Anthropic output burndown is version-aware: 15x for Claude 4.8, 10x for the Claude 5 family,
  5x for every other Anthropic model. `--backend mantle` no longer requires `--tpm` when
  `--itpm` and `--otpm` are given.
- The load and throttle benchmarks resolve TPM quotas live from the quota cache instead of a
  hardcoded table, and the throttle benchmark gains `--drain-cap-s`.
- Adaptive shifting was removed and the documentation now describes the current design.

### Added

- Deploy-time CDK context keys `lambda_architecture`, `bedrock_processor_memory_mb` and
  `queue_processor_memory_mb`, validated at synth.
- Claude Haiku 5.5, Sonnet 5.5, Opus 5.5 and Fable 5.1 (`us.` and `global.` aliases), Grok 4.7
  and Kimi K3 in `MODEL_MAP`. Kimi K3 uses a documented 10M TPM default until Service Quotas
  publishes its quota.
- `make demo` and `make demo-ui`: a demo UI with load profiles, a Start/Stop launcher and an
  end-of-run summary.
- PR Gate workflow running pytest, both offline simulations, cdk-nag synth, black, mypy, bandit
  and detect-secrets.

### Removed

- Pre-5 Claude aliases (`opus-47-mantle`, `global-opus-47`, `opus-48`, `opus-4-8`, `sonnet-46`,
  `haiku-4-5`) and `grok-4-6` from `MODEL_MAP`. A removed alias now fails with a pointer to its
  replacement.
- Legacy architecture diagrams that predated the current design.

### Fixed

- Bedrock clients used botocore's 60 s read timeout, so a non-streaming call longer than a
  minute failed with time left on the Lambda. The read timeout is now 280 s, derived from
  Bedrock Processor's 300 s timeout (`BEDROCK_READ_TIMEOUT_SECONDS`).
- Bedrock Processor skips the Bedrock call when the request already has a terminal status, so a
  Lambda retry of the async event cannot spend tokens twice.
- The admission window query follows `LastEvaluatedKey`. Past 1 MB of consumption records it
  under-counted and over-admitted.
- Sampling parameters are stripped for Claude Haiku 5, Fable 5 and Grok 4.7, which reject
  `temperature` with a 400.
- `make secrets-scan` fails on a new secret instead of absorbing it into the baseline.
- The `deploy.sh` setup banner no longer reports success when the starter package step failed.
- `requirements.lock` installs with `--require-hashes` on Python 3.10, and mypy no longer stalls
  CI by following `aws_cdk` type information.

### Dependencies

- Routine Dependabot updates to aws-cdk-lib, boto3, cryptography, moto, hypothesis, bandit,
  black, mypy and the CodeQL upload action.

## [1.0.0] - 2026-08-28

### Added

- Initial release: a distributed, semaphore-style rate limiter (traffic shaper) for Amazon
  Bedrock that queues overflow and drains it at each model's RPM/TPM pace, built on API Gateway,
  Step Functions, Lambda and DynamoDB and deployed with the AWS CDK.

[1.2.1]: https://github.com/aws-samples/sample-traffic-shaping-for-amazon-bedrock/compare/1.2.0...1.2.1
[1.2.0]: https://github.com/aws-samples/sample-traffic-shaping-for-amazon-bedrock/compare/1.1.0...1.2.0
[1.1.0]: https://github.com/aws-samples/sample-traffic-shaping-for-amazon-bedrock/compare/1.0.0...1.1.0
[1.0.0]: https://github.com/aws-samples/sample-traffic-shaping-for-amazon-bedrock/releases/tag/1.0.0
