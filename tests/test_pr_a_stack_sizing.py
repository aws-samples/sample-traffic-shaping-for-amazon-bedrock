"""Synth-level tests for the processor sizing context (cost-optimization L1 + L2).

bedrock_processor_memory_mb / queue_processor_memory_mb split the old shared
processor_memory_mb (still honored as the fallback), lambda_architecture picks arm64
or x86_64 for every function (the pure-Python layer declares both either way), and
bedrock_processor gets a Bedrock read timeout derived from its own timeout.
Defaults are the measured L2 winner: bedrock_processor 256 MB, every function on
arm64.

Run: python -m pytest tests/test_pr_a_stack_sizing.py -q
"""

import pathlib
import sys

import pytest

cdk = pytest.importorskip("aws_cdk")
assertions = pytest.importorskip("aws_cdk.assertions")

ROOT = pathlib.Path(__file__).resolve().parents[1]

FUNCTIONS = (
    "BedrockProcessorFunction",
    "BudgetManagerFunction",
    "QueueProcessorFunction",
    "OutcomeStreamFunction",
    "FinalizerFunction",
    "ResultFunction",
)


def _template(context=None):
    sys.path.insert(0, str(ROOT / "infrastructure"))
    import semaphore_stack

    if not (ROOT / "infrastructure" / "lambda_layer").is_dir():
        pytest.skip("Lambda asset directories are not available")
    app = cdk.App(context=context or {})
    stack = semaphore_stack.SemaphoreRateLimiterStack(app, "SizingContextTest")
    return assertions.Template.from_stack(stack)


def _functions(template):
    """Stack functions by construct id, excluding CDK's own custom-resource handler."""
    found = template.find_resources("AWS::Lambda::Function")
    out = {}
    for logical_id, res in found.items():
        for name in FUNCTIONS:
            if logical_id.startswith(name):
                out[name] = res["Properties"]
    assert set(out) == set(FUNCTIONS)
    return out


def _layer(template):
    (props,) = [
        r["Properties"] for r in template.find_resources("AWS::Lambda::LayerVersion").values()
    ]
    return props


@pytest.fixture(scope="module")
def default_template():
    return _template()


def test_defaults_are_the_measured_l2_winner(default_template):
    fns = _functions(default_template)
    assert fns["BedrockProcessorFunction"]["MemorySize"] == 256
    assert fns["QueueProcessorFunction"]["MemorySize"] == 512
    assert fns["BudgetManagerFunction"]["MemorySize"] == 1024
    assert all(p["Architectures"] == ["arm64"] for p in fns.values())
    assert _layer(default_template)["CompatibleArchitectures"] == ["x86_64", "arm64"]


def test_explicit_x86_64_restores_the_pre_split_function_sizing():
    template = _template({"lambda_architecture": "x86_64", "processor_memory_mb": "512"})
    fns = _functions(template)
    assert fns["BedrockProcessorFunction"]["MemorySize"] == 512
    assert fns["QueueProcessorFunction"]["MemorySize"] == 512
    assert all("Architectures" not in p for p in fns.values())


def test_read_timeout_env_is_function_timeout_minus_headroom(default_template):
    props = _functions(default_template)["BedrockProcessorFunction"]
    env = props["Environment"]["Variables"]
    assert props["Timeout"] == 300
    assert env["BEDROCK_READ_TIMEOUT_SECONDS"] == "280"


def test_split_keys_size_each_processor_independently():
    fns = _functions(
        _template({"bedrock_processor_memory_mb": "128", "queue_processor_memory_mb": "1024"})
    )
    assert fns["BedrockProcessorFunction"]["MemorySize"] == 128
    assert fns["QueueProcessorFunction"]["MemorySize"] == 1024


def test_shared_key_is_fallback_for_both_and_split_key_wins():
    fns = _functions(_template({"processor_memory_mb": 256, "bedrock_processor_memory_mb": 128}))
    assert fns["BedrockProcessorFunction"]["MemorySize"] == 128
    assert fns["QueueProcessorFunction"]["MemorySize"] == 256


@pytest.mark.parametrize(
    "arch, function_architectures",
    [("arm64", ["arm64"]), ("x86_64", None)],
)
def test_architecture_applies_to_every_function_and_layer_declares_both(
    arch, function_architectures
):
    # x86_64 omits Architectures (Lambda's default), as before the context existed.
    # The layer lists each architecture once for either value.
    template = _template({"lambda_architecture": arch})
    fns = _functions(template)
    assert all(p.get("Architectures") == function_architectures for p in fns.values())
    assert _layer(template)["CompatibleArchitectures"] == ["x86_64", "arm64"]


@pytest.mark.parametrize(
    "context",
    [
        {"bedrock_processor_memory_mb": "127"},
        {"queue_processor_memory_mb": "10241"},
        {"processor_memory_mb": "lots"},
        {"lambda_architecture": "arm"},
        {"lambda_architecture": "aarch64"},
    ],
)
def test_bad_sizing_context_fails_synth(context):
    with pytest.raises(ValueError):
        _template(context)
