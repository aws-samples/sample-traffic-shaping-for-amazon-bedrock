"""Burst-window Query pagination (cost-optimization L6).

One Query page stops at 1 MB (about 3,750 consumption records). Before the fix the
window read returned only the first page, so the gate undercounted and over-admitted.
These tests drive the read through a paged stub table, plus moto for the projection.

Run: python -m pytest tests/test_pr_a_window_pagination.py -q
"""

import pathlib
import sys
import time

import boto3
import pytest
from moto import mock_aws

LAYER = pathlib.Path(__file__).resolve().parents[1] / "infrastructure" / "lambda_layer" / "python"
sys.path.insert(0, str(LAYER))

from shared_service import BurstCapacityExceeded, DynamoService  # noqa: E402

TABLE = "semaphore-single-table"


class PagedTable:
    """Query stub that serves `pages` in order, chained by LastEvaluatedKey."""

    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def query(self, **kwargs):
        self.calls.append(kwargs)
        index = len(self.calls) - 1
        response = {"Items": self.pages[index]}
        if index + 1 < len(self.pages):
            response["LastEvaluatedKey"] = {"pk": "p", "sk": f"page-{index}"}
        return response


def _records(n, tokens, start=0):
    now_ms = int(time.time() * 1000)
    return [{"sk": f"{now_ms - 5000}#r{start + i}", "estimated_tokens": tokens} for i in range(n)]


def _service(pages):
    svc = DynamoService.__new__(DynamoService)
    svc.single_table = PagedTable(pages)
    return svc


def test_query_follows_last_evaluated_key_across_pages():
    svc = _service([_records(3, 10), _records(2, 10, start=3), _records(1, 10, start=5)])
    records = svc.query_consumption_records("m", "BURST", window_seconds=15)
    assert len(records) == 6
    calls = svc.single_table.calls
    assert len(calls) == 3
    assert "ExclusiveStartKey" not in calls[0]
    assert calls[1]["ExclusiveStartKey"] == {"pk": "p", "sk": "page-0"}
    assert calls[2]["ExclusiveStartKey"] == {"pk": "p", "sk": "page-1"}
    assert all(c["ConsistentRead"] is True for c in calls)


def test_gate_sums_tokens_across_pages():
    """Page 1 alone fits the 15 s cap; pages 1 + 2 do not, so the request is shed."""
    svc = _service([_records(5, 100_000), _records(5, 100_000, start=5)])
    kwargs = dict(
        long_window_sec=15,
        short_window_sec=2,
        est_tokens=100_000,
        cap_long_tok=1_000_000,
    )
    with pytest.raises(BurstCapacityExceeded, match="tokens_in_window=1000000"):
        svc._enforce_window_gate("m", **kwargs)

    # Control: seeing only page 1 (the old truncated read), the same request is
    # admitted, because 500k + 100k fits under the 1M cap.
    _service([_records(5, 100_000)])._enforce_window_gate("m", **kwargs)


def test_gate_projects_only_the_fields_it_sums():
    svc = _service([_records(1, 10)])
    # The mantle split-quota shape: two token dimensions.
    gate_args = {
        "long_window_sec": 15,
        "short_window_sec": 2,
        "token_field": "estimated_input_tokens",  # nosec B105  # attribute name, not a secret
        "est_tokens": 1,
        "cap_long_tok": 1_000,
        "token_field2": "estimated_output_tokens",  # nosec B105  # attribute name, not a secret
        "est_tokens2": 1,
        "cap_long_tok2": 1_000,
    }
    svc._enforce_window_gate("m", **gate_args)
    (call,) = svc.single_table.calls
    assert sorted(call["ExpressionAttributeNames"].values()) == [
        "estimated_input_tokens",
        "estimated_output_tokens",
        "sk",
    ]
    assert call["ProjectionExpression"] == ", ".join(call["ExpressionAttributeNames"])


@mock_aws
def test_projection_against_real_query():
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
    svc = DynamoService(single_table_name=TABLE)
    now_ms = int(time.time() * 1000)
    svc.single_table.put_item(
        Item={
            "pk": "MODEL#m#BURST#CONSUMPTION",
            "sk": f"{now_ms - 1000}#r1",
            "estimated_tokens": 42,
            "count": 1,
            "correlation_id": "c1",
        }
    )
    (record,) = svc.query_consumption_records(
        "m", "BURST", 15, projection=["sk", "estimated_tokens"]
    )
    assert set(record) == {"sk", "estimated_tokens"}
    (full,) = svc.query_consumption_records("m", "BURST", 15)
    assert "correlation_id" in full
