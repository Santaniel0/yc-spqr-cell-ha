#!/usr/bin/env python3
"""Delete the Yandex Cloud Notification Service (CNS) topic before `terraform destroy`."""

from __future__ import annotations

import argparse
import os
import sys

import boto3
from botocore.config import Config


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def delete_cns_topic(
    *,
    topic_arn: str,
    endpoint_url: str = "https://notifications.yandexcloud.net/",
    region_name: str = "ru-central1",
    aws_access_key_id: str | None = None,
    aws_secret_access_key: str | None = None,
    verify_ssl: bool = True,
    sns_client=None,
) -> None:
    clean_arn = topic_arn.strip()
    if not clean_arn:
        raise ValueError("topic_arn must be non-empty.")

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
    client.delete_topic(TopicArn=clean_arn)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Delete a CNS topic by ARN")
    parser.add_argument("--topic-arn", default=os.environ.get("CNS_TOPIC_ARN", ""))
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

    if not args.topic_arn.strip():
        print("Error: --topic-arn (or CNS_TOPIC_ARN env var) is required.", file=sys.stderr)
        return 2

    verify_ssl = False if args.no_verify_ssl else _parse_bool(os.environ.get("CNS_VERIFY_SSL"), True)

    delete_cns_topic(
        topic_arn=args.topic_arn,
        endpoint_url=args.endpoint_url,
        region_name=args.region,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID") or None,
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY") or None,
        verify_ssl=verify_ssl,
    )
    print(f"Deleted CNS topic: {args.topic_arn}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
