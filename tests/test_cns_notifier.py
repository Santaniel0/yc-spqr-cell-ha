from __future__ import annotations

import json

import boto3
import pytest
from moto import mock_aws

from app.cns_notifier import CnsCellNotifier
from app.resilience import CellState, CellStateTransition
from scripts import cleanup_cns, setup_cns
from scripts.load_and_chaos import parse_cns_ymq_body, read_ymq_alerts


class FakeSnsClient:
    def __init__(self, *, fail_publish: bool = False) -> None:
        self.published: list[dict] = []
        self.topics: dict[str, dict] = {}
        self.subscriptions: list[dict] = []
        self.fail_publish = fail_publish

    def create_topic(self, Name: str, Attributes: dict | None = None) -> dict:
        arn = f"arn:aws:sns:ru-central1:000000000000:{Name}"
        self.topics[arn] = {"name": Name, "attributes": Attributes or {}}
        return {"TopicArn": arn}

    def subscribe(
        self,
        TopicArn: str,
        Protocol: str,
        Endpoint: str,
        ReturnSubscriptionArn: bool = False,
    ) -> dict:
        sub_arn = f"{TopicArn}:sub-1"
        self.subscriptions.append(
            {
                "TopicArn": TopicArn,
                "Protocol": Protocol,
                "Endpoint": Endpoint,
                "ReturnSubscriptionArn": ReturnSubscriptionArn,
            }
        )
        return {"SubscriptionArn": sub_arn}

    def publish(self, TopicArn: str, Message: str, MessageStructure: str) -> dict:
        if self.fail_publish:
            raise RuntimeError("transient CNS error")
        self.published.append(
            {
                "TopicArn": TopicArn,
                "Message": Message,
                "MessageStructure": MessageStructure,
            }
        )
        return {"MessageId": f"msg-{len(self.published)}"}

    def delete_topic(self, TopicArn: str) -> dict:
        self.topics.pop(TopicArn, None)
        return {}


class FakeSqsClient:
    """Simulates multi-poll YMQ returning Yandex CNS raw JSON payloads without AWS SNS envelope."""

    def __init__(self, batches: list[list[dict]]) -> None:
        self._batches = list(batches)
        self.deleted: list[str] = []

    def receive_message(self, QueueUrl: str, MaxNumberOfMessages: int, WaitTimeSeconds: int) -> dict:
        _ = (QueueUrl, MaxNumberOfMessages, WaitTimeSeconds)
        if not self._batches:
            return {"Messages": []}
        return {"Messages": self._batches.pop(0)}

    def delete_message(self, QueueUrl: str, ReceiptHandle: str) -> dict:
        _ = QueueUrl
        self.deleted.append(ReceiptHandle)
        return {}


def test_cns_setup_publish_and_cleanup_contract() -> None:
    fake_sns = FakeSnsClient()
    created = setup_cns.create_cns_topic_and_subscribe(
        topic_name="spqr-cell-alerts",
        ymq_queue_url="https://message-queue.api.cloud.yandex.net/b1g/dj6/spqr-cell-alerts",
        sqs_service_account_id="aje1234567890",
        sns_client=fake_sns,
    )
    topic_arn = created["topic_arn"]
    assert fake_sns.topics[topic_arn]["attributes"]["SQSServiceAccountId"] == "aje1234567890"
    assert fake_sns.subscriptions[0]["Protocol"] == "sqs"
    assert fake_sns.subscriptions[0]["ReturnSubscriptionArn"] is True

    notifier = CnsCellNotifier(
        topic_arn=topic_arn, sns_client=fake_sns, async_publish=False
    )
    assert notifier.enabled is True
    assert notifier.verify_ssl is True

    degraded = CellStateTransition(
        cell_id="cell-1",
        old_state=CellState.CLOSED,
        new_state=CellState.OPEN,
        event_type="CELL_DEGRADED",
        reason="TimeoutError: shard1 tcp blackhole",
        timestamp=100.0,
    )
    msg_id = notifier.publish_transition(degraded)
    assert msg_id == "msg-1"

    # Intermediate probe failures must not spam CELL_DEGRADED
    probe_fail = CellStateTransition(
        cell_id="cell-1",
        old_state=CellState.HALF_OPEN,
        new_state=CellState.OPEN,
        event_type="CELL_PROBE_FAILED",
        reason="probe failed",
        timestamp=110.0,
    )
    assert notifier.publish_transition(probe_fail) is None

    recovered = CellStateTransition(
        cell_id="cell-1",
        old_state=CellState.HALF_OPEN,
        new_state=CellState.CLOSED,
        event_type="CELL_RECOVERED",
        reason="Half-open probe succeeded",
        timestamp=120.0,
    )
    assert notifier.publish_transition(recovered) == "msg-2"
    assert len(fake_sns.published) == 2

    first_outer = json.loads(fake_sns.published[0]["Message"])
    assert fake_sns.published[0]["MessageStructure"] == "json"
    first_body = json.loads(first_outer["sqs"])
    assert first_body["event"] == "CELL_DEGRADED"
    assert first_body["cell_id"] == "cell-1"
    assert first_body["new_state"] == "OPEN"

    second_body = json.loads(json.loads(fake_sns.published[1]["Message"])["sqs"])
    assert second_body["event"] == "CELL_RECOVERED"
    assert second_body["new_state"] == "CLOSED"

    cleanup_cns.delete_cns_topic(topic_arn=topic_arn, sns_client=fake_sns)
    assert topic_arn not in fake_sns.topics


def test_setup_cns_rejects_empty_sqs_service_account_id_and_cli_exit_code_2() -> None:
    fake_sns = FakeSnsClient()
    with pytest.raises(ValueError, match="sqs_service_account_id"):
        setup_cns.create_cns_topic_and_subscribe(
            topic_name="spqr-cell-alerts",
            ymq_queue_url="https://message-queue.api.cloud.yandex.net/b1g/dj6/q",
            sqs_service_account_id="   ",
            sns_client=fake_sns,
        )
    with pytest.raises(ValueError, match="ymq_queue_url"):
        setup_cns.create_cns_topic_and_subscribe(
            topic_name="spqr-cell-alerts",
            ymq_queue_url="",
            sqs_service_account_id="aje123",
            sns_client=fake_sns,
        )
    assert setup_cns.main(["--ymq-queue-url", "", "--sa-id", ""]) == 2


def test_cleanup_cns_cli_requires_topic_arn() -> None:
    with pytest.raises(ValueError, match="topic_arn"):
        cleanup_cns.delete_cns_topic(topic_arn="  ", sns_client=FakeSnsClient())
    assert cleanup_cns.main(["--topic-arn", ""]) == 2


def test_cns_notifier_async_publish_and_publish_client_error_is_non_fatal() -> None:
    fake_sns = FakeSnsClient()
    notifier = CnsCellNotifier(
        topic_arn="arn:aws:sns:ru-central1:000000000000:alerts",
        sns_client=fake_sns,
        async_publish=True,
    )
    transition = CellStateTransition(
        cell_id="cell-1",
        old_state=CellState.CLOSED,
        new_state=CellState.OPEN,
        event_type="CELL_DEGRADED",
        reason="async test",
        timestamp=1.0,
    )
    assert notifier.publish_transition(transition) == "async"
    notifier.close(wait=True)
    assert len(fake_sns.published) == 1

    failing_sns = FakeSnsClient(fail_publish=True)
    failing_notifier = CnsCellNotifier(
        topic_arn="arn:aws:sns:ru-central1:000000000000:alerts",
        sns_client=failing_sns,
        async_publish=False,
    )
    assert failing_notifier.publish_transition(transition) is None


def test_read_ymq_alerts_parses_yandex_cns_raw_json_without_sns_envelope() -> None:
    raw_degraded = json.dumps(
        {"event": "CELL_DEGRADED", "cell_id": "cell-1", "new_state": "OPEN"}
    )
    raw_recovered = json.dumps(
        {"event": "CELL_RECOVERED", "cell_id": "cell-1", "new_state": "CLOSED"}
    )
    fake_sqs = FakeSqsClient(
        batches=[
            [{"MessageId": "m1", "Body": raw_degraded, "ReceiptHandle": "rh-1"}],
            [
                {"MessageId": "m2", "Body": raw_recovered, "ReceiptHandle": "rh-2"},
                {"MessageId": "m3", "Body": "not-json{", "ReceiptHandle": "rh-3"},
            ],
        ]
    )
    alerts = read_ymq_alerts(
        "https://message-queue.api.cloud.yandex.net/b1g/dj6/q",
        max_messages=5,
        delete_after_read=True,
        max_polls=3,
        sqs_client=fake_sqs,
    )
    assert len(alerts) == 3
    assert alerts[0]["body"]["event"] == "CELL_DEGRADED"
    assert alerts[1]["body"]["event"] == "CELL_RECOVERED"
    assert alerts[2]["body"] == {"raw": "not-json{"}
    assert fake_sqs.deleted == ["rh-1", "rh-2", "rh-3"]
    assert read_ymq_alerts("https://example.invalid/q", max_messages=0, sqs_client=fake_sqs) == []


@mock_aws
def test_cns_notifier_end_to_end_with_moto_sns_sqs() -> None:
    sns = boto3.client("sns", region_name="us-east-1")
    sqs = boto3.client("sqs", region_name="us-east-1")

    queue_url = sqs.create_queue(QueueName="spqr-cell-alerts")["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    topic_arn = sns.create_topic(Name="spqr-cell-alerts")["TopicArn"]
    sns.subscribe(TopicArn=topic_arn, Protocol="sqs", Endpoint=queue_arn)

    notifier = CnsCellNotifier(topic_arn=topic_arn, sns_client=sns, async_publish=False)
    msg_id = notifier.publish_transition(
        CellStateTransition(
            cell_id="cell-1",
            old_state=CellState.CLOSED,
            new_state=CellState.OPEN,
            event_type="CELL_DEGRADED",
            reason="shard1 stopped",
            timestamp=42.0,
        )
    )
    assert msg_id

    # Verify read_ymq_alerts unwraps moto's AWS SNS envelope as well as raw Yandex CNS JSON
    alerts = read_ymq_alerts(queue_url, max_messages=5, max_polls=1, wait_time_seconds=0, sqs_client=sqs)
    assert len(alerts) == 1
    assert alerts[0]["body"]["event"] == "CELL_DEGRADED"
    assert alerts[0]["body"]["cell_id"] == "cell-1"
    assert parse_cns_ymq_body(json.dumps({"event": "CELL_RECOVERED"}))["event"] == "CELL_RECOVERED"


def test_disabled_notifier_is_safe_noop() -> None:
    notifier = CnsCellNotifier(topic_arn="", async_publish=False)
    assert notifier.enabled is False
    assert (
        notifier.publish_transition(
            CellStateTransition(
                cell_id="cell-1",
                old_state=CellState.CLOSED,
                new_state=CellState.OPEN,
                event_type="CELL_DEGRADED",
                reason="test",
                timestamp=1.0,
            )
        )
        is None
    )
