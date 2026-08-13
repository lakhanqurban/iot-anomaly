"""Idempotently create the Pub/Sub topic + pull subscription used by the demo.

Works against the local emulator (PUBSUB_EMULATOR_HOST set) or Cloud Pub/Sub.
Retries a few times to survive emulator startup races in docker-compose.

Example
-------
$env:PUBSUB_EMULATOR_HOST="localhost:8085"
python scripts/setup_pubsub.py --project local-project --topic sensors --subscription sensors-sub
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from typing import Optional


def ensure_topic(publisher, project: str, topic: str) -> str:
    topic_path = f"projects/{project}/topics/{topic}"
    for attempt in range(10):
        try:
            publisher.create_topic(request={"name": topic_path})
            print(f"Created topic {topic_path}")
            return topic_path
        except Exception as exc:  # noqa: BLE001 - already-exists is the happy path
            if "already exists" in str(exc).lower():
                print(f"Topic {topic_path} already exists.")
                return topic_path
            print(f"Topic creation attempt {attempt + 1} failed: {exc}")
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"Could not create topic {topic_path}")


def ensure_subscription(subscriber, project: str, topic_path: str,
                        subscription: str) -> Optional[str]:
    sub_path = f"projects/{project}/subscriptions/{subscription}"
    for attempt in range(10):
        try:
            request = {
                "name": sub_path,
                "topic": topic_path,
                "ack_deadline_seconds": 60,
            }
            subscriber.create_subscription(request=request)
            print(f"Created subscription {sub_path}")
            return sub_path
        except Exception as exc:  # noqa: BLE001
            if "already exists" in str(exc).lower():
                print(f"Subscription {sub_path} already exists.")
                return sub_path
            print(f"Subscription attempt {attempt + 1} failed: {exc}")
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"Could not create subscription {sub_path}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Create Pub/Sub topic + subscription.")
    parser.add_argument("--project", default=os.environ.get("PUBSUB_PROJECT_ID", "local-project"))
    parser.add_argument("--topic", default="sensors")
    parser.add_argument("--subscription", default="sensors-sub")
    args = parser.parse_args()

    from google.cloud import pubsub_v1  # deferred import

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()

    topic_path = ensure_topic(publisher, args.project, args.topic)
    ensure_subscription(subscriber, args.project, topic_path, args.subscription)
    print("Pub/Sub ready.")
    return 0


if __name__ == "__main__":
    sys.exit(main())