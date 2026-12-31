# Amazon Bedrock inference endpoints: the four paths

A given Bedrock model can be reached through more than one distinct path, and each path
has its own model-ID convention, its own endpoint, and its own quota. This doc catalogs the
four paths that matter for this project's `MODEL_MAP` (`scripts/create_model_config.py`) and
how quota lookups and inference-profile matching treat each one.

## The four paths

### 1. Global CRIS (cross-region inference, global pool)

- **ID prefix:** `global.` — e.g. `global.anthropic.claude-opus-5-5`
- **Endpoint:** `bedrock-runtime`
- **What it is:** an inference profile that pools capacity across all AWS regions
  worldwide. Requests can land in any region in the pool.
- **Priority:** AWS's preferred path. Global and regional CRIS are both primary targets for
  this project.

### 2. Regional / geo CRIS (cross-region inference, regional pool)

- **ID prefix:** a region-group prefix such as `us.`, `eu.`, `apac.` — e.g.
  `us.anthropic.claude-sonnet-5`
- **Endpoint:** `bedrock-runtime`
- **What it is:** an inference profile that pools capacity across a smaller set of regions
  within one geography (e.g. all US regions), rather than worldwide.
- **Priority:** primary, alongside global CRIS, with a narrower pool.

### 3. Mantle (bare model ID, alternate endpoint)

- **ID form:** the bare model ID with no region or CRIS prefix — e.g.
  `anthropic.claude-sonnet-5`. In this repo, requested via `--backend mantle`.
- **Endpoint:** `bedrock-mantle`, a separate endpoint from `bedrock-runtime` with its own
  request and response shape (Anthropic Messages API, OpenAI Responses API, and so on,
  depending on the model).
- **Priority:** secondary/optional for this project's purposes. Use it only when a model
  requires it or when explicitly testing the mantle backend.

### 4. On-demand (bare model ID, single-region, no CRIS)

- **ID form:** the bare model ID, same shape as mantle's bare ID — e.g.
  `amazon.nova-lite-v1:0` — but invoked against `bedrock-runtime` directly, with no
  cross-region inference profile involved. Single-region, no pooling.
- **Endpoint:** `bedrock-runtime`
- **Status in this project:** used by the `MODEL_MAP` (`scripts/create_model_config.py`)
  entries that map to a bare model ID on the default runtime backend: `nova-lite-sr`
  (`amazon.nova-lite-v1:0`, kept specifically to enforce per-region quotas), `glm-5`
  (`zai.glm-5`, which has no CRIS profile), `nemotron-3-super-120b` and `minimax-m2-5`.
  It shares the bare ID shape with mantle; the endpoint (`bedrock-runtime` vs
  `bedrock-mantle`) is what tells them apart.

## AWS quota-name patterns

Each of the four paths has its own Service Quotas entry. Quota names differ between AWS
documentation pages and change over time; `scripts/get_bedrock_quotas.py` matches them by
substring from `ListServiceQuotas`. Treat the patterns below as examples:

| Path | Quota name pattern |
|---|---|
| Global CRIS | `Global cross-region model inference {tokens\|requests} per minute for X` |
| Regional/geo CRIS | `Cross-region model inference {tokens\|requests} per minute for X` |
| Mantle | `[bedrock-mantle endpoint] {Input\|Output} tokens per minute for X` |
| On-demand | `On-demand model inference {tokens\|requests} per minute for X` |

`X` is the model-family/name portion of the quota description. Note that mantle's quota
name is the only one split into separate Input/Output token quotas rather than a single
combined tokens-per-minute figure — this lines up with mantle's split `--itpm`/`--otpm`
configuration in `scripts/create_model_config.py`.

## The unique key is `inferenceProfileId`, not the base model

**The unique identity of an inference profile is its `inferenceProfileId` — not the base
model it resolves to.**

`bedrock.list_inference_profiles()` and `bedrock.get_inference_profile()` expose the
underlying base model directly, via `models[].modelArn` on each profile. But a `global.X`
profile and a `us.X` profile (or `eu.X`, `apac.X`, etc.) that both resolve to the same base
model `X` are **two distinct inference profiles**, each carrying its own separate quota.

This is expected. When processing inference-profile or quota data:

- Never dedupe or merge two profiles just because `models[].modelArn` shows the same base
  model underneath. A shared base model is normal — it's the same underlying model exposed
  through two different pooling strategies (global vs. regional), each independently
  rate-limited.
- Use `inferenceProfileId` as the key for anything that needs to track "one distinct
  billable/throttleable thing." Grouping or keying by base model instead will silently
  collapse legitimately separate quotas into one.
- `list_inference_profiles()`/`get_inference_profile()` are the *only* reliable way to get
  ground-truth profile-to-base-model mapping. The prefix convention (`global.`, `us.`, bare
  ID) is a strong hint but is not a substitute for checking `models[].modelArn` — don't
  infer the base model from the ID string alone when the API can tell you directly.

## Scope: which models this applies to

This taxonomy is scoped to whatever is **currently listed in `MODEL_MAP`** in
`scripts/create_model_config.py` — i.e., the latest and previous-generation models this
project actively configures.

Explicitly **out of scope for `MODEL_MAP`**, even though real inference-profile and quota
data for them exists in the account:

- Claude models before Claude 5 (Sonnet 3/4/4.5/4.6, Haiku 3/4/4.5, Opus 4.x). These are
  not all retired: as of 2026-11-03, `ListFoundationModels` in us-east-1 shows Sonnet 4.6,
  Haiku 4.5 and Opus 4.5 through 4.8 as `ACTIVE`, and only Opus 4.1 and Sonnet 4.5 as
  `LEGACY`. They are out of scope because this project no longer configures them, not
  because Bedrock has retired them.
- Llama models other than the two Llama 4 entries `MODEL_MAP` does configure
  (`llama4-maverick`, `llama4-scout`) — e.g. the Llama 3.x family.

If you're matching quota data or inference profiles against `MODEL_MAP` entries, match only
what `MODEL_MAP` lists, and don't expand that matching to cover these models just because
their data is present in the same account-level results.

Mantle and on-demand are supported where a model requires them, but they are not the default
target when adding new models or reconciling quota data against `MODEL_MAP`.
