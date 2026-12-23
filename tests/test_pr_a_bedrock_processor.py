"""Bedrock read timeout (cost-optimization L1) and the terminal-status guard (L6).

L1: every Bedrock client (the processor's Converse client, the layer's runtime
client and both mantle HTTP paths) carries a read timeout just under the Lambda
timeout instead of botocore's 60 s default.

L6: a retried async event for a request whose STATUS is already terminal must not
call Bedrock again and must not touch the task token. moto backs the STATUS reads.

Run: python -m pytest tests/test_pr_a_bedrock_processor.py -q
"""

import importlib.util
import os
import pathlib
import sys
from unittest import mock

import boto3
import pytest
from botocore.credentials import Credentials
from moto import mock_aws

ROOT = pathlib.Path(__file__).resolve().parents[1]
LAYER = ROOT / "infrastructure" / "lambda_layer" / "python"
HANDLERS = ROOT / "infrastructure" / "lambda_handlers"
sys.path.insert(0, str(LAYER))
sys.path.insert(0, str(HANDLERS))

TABLE = "semaphore-single-table"
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("SINGLE_TABLE_NAME", TABLE)

import bedrock_processor  # noqa: E402
from shared_service import DynamoService  # noqa: E402
from shared_service import bedrock_client  # noqa: E402

# ── L1: read timeout ──────────────────────────────────────────────────────────


def _assert_bedrock_config(config, read_timeout=280):
    assert config.read_timeout == read_timeout
    assert config.connect_timeout == 5
    assert config.retries["total_max_attempts"] == 1  # retries unchanged


def test_processor_converse_client_has_read_timeout():
    _assert_bedrock_config(bedrock_processor.bedrock_runtime.meta.config)


def test_layer_runtime_client_has_read_timeout():
    client = bedrock_client.RuntimeConverseClient({})
    _assert_bedrock_config(client._client.meta.config)


def test_read_timeout_comes_from_stack_env(monkeypatch):
    """The stack sets BEDROCK_READ_TIMEOUT_SECONDS; load a fresh copy to read it."""
    monkeypatch.setenv("BEDROCK_READ_TIMEOUT_SECONDS", "123")
    spec = importlib.util.spec_from_file_location(
        "_bedrock_client_env_copy", LAYER / "shared_service" / "bedrock_client.py"
    )
    assert spec is not None and spec.loader is not None
    fresh = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fresh)
    assert fresh.BEDROCK_READ_TIMEOUT_SECONDS == 123
    assert fresh._NO_RETRY_CONFIG.read_timeout == 123


@pytest.mark.parametrize(
    "client_cls", [bedrock_client.MantleMessagesClient, bedrock_client.OpenAIResponsesClient]
)
def test_mantle_http_paths_use_the_same_timeouts(client_cls):
    session = mock.Mock()
    session.get_credentials.return_value = Credentials("testing", "testing")
    client = client_cls({"region": "us-east-1"}, session=session)
    response = mock.Mock(status=500, data=b"{}")
    with mock.patch("urllib3.PoolManager") as pool:
        pool.return_value.request.return_value = response
        client.invoke(model_id="m", prompt="hi", max_tokens=10)
    timeout = pool.return_value.request.call_args.kwargs["timeout"]
    assert timeout.connect_timeout == 5
    assert timeout.read_timeout == 280


# ── L6: terminal-status guard ─────────────────────────────────────────────────


def _make_table():
    ddb = boto3.resource("dynamodb", region_name="us-east-1")
    ddb.create_table(
        TableName=TABLE,
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    return ddb.Table(TABLE)


def _seed_status(table, request_id, state):
    table.put_item(Item={"pk": f"REQUEST#{request_id}", "sk": "STATUS", "state": state})


EVENT = {
    "task_token": "token-1",  # nosec B105  # test placeholder SFN task token, not a secret
    "model_id": "global.anthropic.claude-sonnet-5-5",
    "request_id": "req-1",
    "tenant_id": "tenant-1",
    "correlation_id": "corr-1",
    "request_payload": {"prompt": "hello", "max_tokens": 10},
}

CONVERSE_OK = {
    "output": {"message": {"role": "assistant", "content": [{"text": "hi"}]}},
    "usage": {"inputTokens": 3, "outputTokens": 2},
}


@pytest.fixture
def processor(monkeypatch):
    """bedrock_processor with its AWS clients mocked (DynamoDB stays on moto)."""
    monkeypatch.setattr(bedrock_processor, "BEDROCK_INVOKE_JITTER_MS", 0)
    monkeypatch.setattr(bedrock_processor, "SINGLE_TABLE_NAME", TABLE)
    for name in ("sfn_client", "sqs_client", "s3_client", "bedrock_runtime"):
        monkeypatch.setattr(bedrock_processor, name, mock.MagicMock())
    bedrock_processor.bedrock_runtime.converse.return_value = CONVERSE_OK
    return bedrock_processor


@pytest.mark.parametrize("state", ["SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"])
@mock_aws
def test_terminal_status_skips_bedrock_and_callback(processor, state):
    _seed_status(_make_table(), "req-1", state)
    result = processor.handler(dict(EVENT), None)
    processor.bedrock_runtime.converse.assert_not_called()
    processor.sfn_client.send_task_success.assert_not_called()
    processor.sfn_client.send_task_failure.assert_not_called()
    processor.sfn_client.describe_execution.assert_not_called()
    assert result["statusCode"] == 200
    assert result["body"]["state"] == state


@pytest.mark.parametrize("state", ["PENDING", "QUEUED", None])
@mock_aws
def test_non_terminal_or_absent_status_proceeds(processor, state):
    table = _make_table()
    if state:
        _seed_status(table, "req-1", state)
    result = processor.handler(dict(EVENT), None)
    processor.bedrock_runtime.converse.assert_called_once()
    processor.sfn_client.send_task_success.assert_called_once()
    assert result["statusCode"] == 200
    # The success path then wrote the terminal state the guard keys on.
    item = table.get_item(Key={"pk": "REQUEST#req-1", "sk": "STATUS"})["Item"]
    assert item["state"] == "SUCCEEDED"


@mock_aws
def test_retry_after_success_does_not_rebuy_tokens(processor):
    """The scenario the guard exists for: same event delivered twice."""
    _seed_status(_make_table(), "req-1", "PENDING")
    processor.handler(dict(EVENT), None)
    processor.handler(dict(EVENT), None)
    processor.bedrock_runtime.converse.assert_called_once()
    processor.sfn_client.send_task_success.assert_called_once()


@mock_aws
def test_guard_read_error_fails_open(processor):
    _make_table()
    with mock.patch.object(DynamoService, "get_request_state", side_effect=RuntimeError("ddb")):
        processor.handler(dict(EVENT), None)
    processor.bedrock_runtime.converse.assert_called_once()


def test_get_request_state_is_one_consistent_projected_getitem():
    svc = DynamoService.__new__(DynamoService)
    svc.single_table = mock.MagicMock()
    svc.single_table.get_item.return_value = {"Item": {"state": "FAILED"}}
    assert svc.get_request_state("r9") == "FAILED"
    kwargs = svc.single_table.get_item.call_args.kwargs
    assert svc.single_table.get_item.call_count == 1
    assert kwargs["Key"] == {"pk": "REQUEST#r9", "sk": "STATUS"}
    assert kwargs["ConsistentRead"] is True
    assert kwargs["ProjectionExpression"] == "#state"
    svc.single_table.get_item.return_value = {}
    assert svc.get_request_state("r9") is None
