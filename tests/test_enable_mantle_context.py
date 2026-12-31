"""Synth-level test for the enable_mantle context flag.

deploy.sh always passes `--context enable_mantle=<value>`, so the CLI hands the
stack a string. "false" must not grant bedrock-mantle:CreateInference.

Run: python -m pytest tests/test_enable_mantle_context.py -q
"""

import json
import pathlib
import sys

import pytest

cdk = pytest.importorskip("aws_cdk")
assertions = pytest.importorskip("aws_cdk.assertions")

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _has_mantle_grant(context):
    sys.path.insert(0, str(ROOT / "infrastructure"))
    import semaphore_stack

    if not (ROOT / "infrastructure" / "lambda_layer").is_dir():
        pytest.skip("Lambda asset directories are not available")
    app = cdk.App(context=context)
    stack = semaphore_stack.SemaphoreRateLimiterStack(app, "MantleContextTest")
    policies = assertions.Template.from_stack(stack).find_resources("AWS::IAM::Policy")
    return "bedrock-mantle:CreateInference" in json.dumps(policies)


@pytest.mark.parametrize(
    "context, expected",
    [
        ({}, False),
        ({"enable_mantle": "false"}, False),
        ({"enable_mantle": "False"}, False),
        ({"enable_mantle": False}, False),
        ({"enable_mantle": "true"}, True),
        ({"enable_mantle": True}, True),
    ],
)
def test_enable_mantle_context_parsing(context, expected):
    assert _has_mantle_grant(context) is expected
