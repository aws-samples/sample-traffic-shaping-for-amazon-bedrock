# Regional considerations

The shaper itself runs in any commercial Region, but the Bedrock models it fronts vary by Region,
and the admission gate is configured per model ID. Before you deploy anywhere other
than `us-east-1`, confirm your target model is available in that region and note its real quota. A
model ID valid in `us-east-1` may not exist — or may carry a different quota — elsewhere, and
cross-region inference-profile prefixes (`us.`, `eu.`, `global.`) are themselves per-geography.

## Choose the deploy Region

The stack deploys to `us-east-1` unless you pass `-c region=<region>`; it does not read
`AWS_REGION` or `CDK_DEFAULT_REGION`. `make deploy` (`deploy.sh`) does not pass a Region, so it
always deploys to `us-east-1`. For another Region, deploy from the repo root and keep the Mantle
flag that `make deploy` would set:

```bash
cdk deploy -c region=<region> -c enable_mantle=true --outputs-file cdk-outputs.json
```

Then build `config.env` from `config.env.template` with the values in `cdk-outputs.json`. Do not
rerun `make deploy` afterwards: it would deploy a second stack in `us-east-1`.

## Confirm model availability, then configure

```bash
# 1. list foundation models actually available in your target region
aws bedrock list-foundation-models --region <region> \
  --query "modelSummaries[].modelId" --output table

# 2. (cross-region inference) list the inference profiles that resolve there
aws bedrock list-inference-profiles --region <region> \
  --query "inferenceProfileSummaries[].inferenceProfileId" --output table

# 3. create the shaper config with the exact in-region model ID and its real quota
make create-config MODEL=<in-region-model-id> TPM=<tpm> [RPM=<rpm>]
```

## Official AWS guidance (source of truth)

Model-by-region support changes frequently — rely on the AWS docs rather than any static table:

- [Models at a glance](https://docs.aws.amazon.com/bedrock/latest/userguide/model-cards.html) — each model's card lists its Regions.
- [Cross-region inference](https://docs.aws.amazon.com/bedrock/latest/userguide/cross-region-inference.html) — which inference-profile prefixes resolve where.
- [Amazon Bedrock endpoints and quotas](https://docs.aws.amazon.com/general/latest/gr/bedrock.html) — regional endpoints and default service quotas.

> **Commercial partition only.** The stack hard-codes the `aws` partition in several ARNs (the WAF
> association, the Bedrock, Step Functions and Mantle IAM resources, and the CloudWatch Logs KMS
> condition), so it does not deploy to `aws-cn` or `aws-us-gov` without code changes.
