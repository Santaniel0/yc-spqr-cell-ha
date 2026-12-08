"""Compact Yandex Cloud Notification Service (CNS -> YMQ) publisher for cell events."""

from __future__ import annotations

import concurrent.futures
import json
import logging
from datetime import datetime, timezone
from typing import Any

from app.resilience import CellStateTransition

logger = logging.getLogger(__name__)

PUBLISHED_EVENT_TYPES = frozenset({"CELL_DEGRADED", "CELL_RECOVERED"})


class CnsCellNotifier:
    """Publishes CELL_DEGRADED / CELL_RECOVERED transitions to a CNS topic subscribed to YMQ."""

    def __init__(
        self,
        *,
        topic_arn: str,
        endpoint_url: str = "https://notifications.yandexcloud.net/",
        region_name: str = "ru-central1",
        aws_access_key_id: str = "",
        aws_secret_access_key: str = "",
        verify_ssl: bool = True,
        sns_client: Any | None = None,
        async_publish: bool = True,
        max_workers: int = 2,
    ) -> None:
        self.topic_arn = topic_arn.strip()
        self.endpoint_url = endpoint_url
        self.region_name = region_name
        self.verify_ssl = verify_ssl
        self.async_publish = async_publish
        self._client = sns_client
        self._executor: concurrent.futures.ThreadPoolExecutor | None = None

        if self._client is None and self.topic_arn:
            import boto3
            from botocore.config import Config

            self._client = boto3.client(
                "sns",
                endpoint_url=endpoint_url,
                region_name=region_name,
                aws_access_key_id=aws_access_key_id or None,
                aws_secret_access_key=aws_secret_access_key or None,
                verify=verify_ssl,
                config=Config(
                    connect_timeout=3,
                    read_timeout=5,
                    retries={"max_attempts": 2, "mode": "standard"},
                ),
            )

        if self.enabled and self.async_publish:
            self._executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=max(1, max_workers),
                thread_name_prefix="cns-publish",
            )

    @property
    def enabled(self) -> bool:
        return bool(self.topic_arn and self._client is not None)

    def build_payload(self, transition: CellStateTransition) -> dict[str, Any]:
        return {
            "event": transition.event_type,
            "cell_id": transition.cell_id,
            "old_state": transition.old_state.value,
            "new_state": transition.new_state.value,
            "reason": transition.reason,
            "emitted_at": datetime.now(timezone.utc).isoformat(),
        }

    def publish_transition(self, transition: CellStateTransition) -> str | None:
        if not self.enabled or transition.event_type not in PUBLISHED_EVENT_TYPES:
            return None

        payload_json = json.dumps(self.build_payload(transition), ensure_ascii=False)
        message = json.dumps({"default": payload_json, "sqs": payload_json}, ensure_ascii=False)

        def _send() -> str | None:
            try:
                resp = self._client.publish(
                    TopicArn=self.topic_arn,
                    Message=message,
                    MessageStructure="json",
                )
                return str(resp.get("MessageId", ""))
            except Exception:
                logger.exception("Failed to publish %s to CNS topic", transition.event_type)
                return None

        if self.async_publish and self._executor is not None:
            self._executor.submit(_send)
            return "async"
        return _send()

    def close(self, wait: bool = True) -> None:
        if self._executor is not None:
            self._executor.shutdown(wait=wait)
            self._executor = None
