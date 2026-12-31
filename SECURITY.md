# Security Policy

## Reporting a vulnerability

If you discover a potential security issue in this project, notify AWS Security through the
[vulnerability reporting page](https://aws.amazon.com/security/vulnerability-reporting/). Do not
open a public GitHub issue.

## Scope

This policy covers:

- The CDK infrastructure code and Lambda handlers
- The DynamoDB access patterns and admission logic
- The API Gateway and its regional WAF web ACL
- Test scripts that interact with AWS services

## Security design

- API Gateway uses IAM (SigV4) authorization on `/invoke` and `/result`. There is no
  unauthenticated access.
- A regional WAF web ACL on the API Gateway stage rate-limits per tenant (`X-Tenant-ID`) and
  per IP.
- DynamoDB, S3, SQS, CloudWatch Logs and Lambda environment variables are encrypted with one
  customer-managed KMS key.
- Lambda functions use least-privilege IAM. Exceptions are documented as cdk-nag suppressions
  with a written justification.
- No secrets or credentials are stored in code. All authentication uses IAM roles.
