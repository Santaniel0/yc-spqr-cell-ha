#!/usr/bin/env python3
"""Create a Yandex Cloud Notification Service (CNS) topic and subscribe a YMQ queue."""

from __future__ import annotations

import argparse
import json
import os
import sys

import boto3
from botocore.config import Config


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def create_cns_topic_and_subscribe(
    *,
    topic_name: str,
    ymq_queue_url: str,
    sqs_service_account_id: str,
    endpoint_url: str = "https://notifications.yandexcloud.net/",
    region_name: str = "ru-central1",
    aws_access_key_id: str | None = None,
    aws_secret_access_key: str | None = None,
    verify_ssl: bool = True,
    sns_client=None,
) -> dict[str, str]:
    clean_topic = topic_name.strip()
    clean_queue = ymq_queue_url.strip()
    clean_sa_id = sqs_service_account_id.strip()
    if not clean_topic:
        raise ValueError("topic_name must be non-empty.")
    if not clean_queue:
        raise ValueError("ymq_queue_url must be non-empty.")
    if not clean_sa_id:
        raise ValueError("sqs_service_account_id must be non-empty.")

    client = sns_client or boto3.client(
        "sns",
        endpoint_url=endpoint_url,
        region_name=region_name,
        aws_access_key_id=(aws_access_key_id or None),
        aws_secret_access_key=(aws_secret_access_key or None),
        verify=verify_ssl,
        config=Config(
            connect_timeout=5,
            read_timeout=10,
            retries={"max_attempts": 2, "mode": "standard"},
        ),
    )
    topic_resp = client.create_topic(
        Name=clean_topic,
        Attributes={"SQSServiceAccountId": clean_sa_id},
    )
    topic_arn = topic_resp["TopicArn"]

    sub_resp = client.subscribe(
        TopicArn=topic_arn,
        Protocol="sqs",
        Endpoint=clean_queue,
        ReturnSubscriptionArn=True,
    )
    return {
        "topic_arn": topic_arn,
        "subscription_arn": sub_resp.get("SubscriptionArn", ""),
        "ymq_queue_url": clean_queue,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Create CNS topic and subscribe YMQ queue")
    parser.add_argument("--topic-name", default="spqr-cell-alerts-topic")
    parser.add_argument("--ymq-queue-url", default=os.environ.get("YMQ_QUEUE_URL", ""))
    parser.add_argument("--sa-id", default=os.environ.get("CNS_SERVICE_ACCOUNT_ID", ""))
    parser.add_argument(
        "--endpoint-url",
        default=os.environ.get("CNS_ENDPOINT_URL", "https://notifications.yandexcloud.net/"),
    )
    parser.add_argument("--region", default=os.environ.get("CNS_REGION", "ru-central1"))
    parser.add_argument(
        "--no-verify-ssl",
        action="store_true",
        help="Disable TLS certificate verification (not recommended; default follows CNS_VERIFY_SSL=true)",
    )
    args = parser.parse_args(argv)

    if not args.ymq_queue_url.strip() or not args.sa_id.strip():
        print("Error: --ymq-queue-url and --sa-id are required.", file=sys.stderr)
        return 2

    verify_ssl = False if args.no_verify_ssl else _parse_bool(os.environ.get("CNS_VERIFY_SSL"), True)

    result = create_cns_topic_and_subscribe(
        topic_name=args.topic_name,
        ymq_queue_url=args.ymq_queue_url,
        sqs_service_account_id=args.sa_id,
        endpoint_url=args.endpoint_url,
        region_name=args.region,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID") or None,
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY") or None,
        verify_ssl=verify_ssl,
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
