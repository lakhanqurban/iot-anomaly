"""Simulate IoT sensor logs for local testing and training data.

Generates realistic temperature readings (normal distribution around a mean)
with configurable anomaly and schema-invalid ratios, then either writes them
to a JSONL file, publishes them to a Pub/Sub topic, or both.

Examples
--------
Write 500 records to a file:
    python scripts/simulator.py --output data/sample_logs.jsonl --records 500

Publish 2000 messages to the local Pub/Sub emulator:
    $env:PUBSUB_EMULATOR_HOST="localhost:8085"
    python scripts/simulator.py --project local-project \
        --topic projects/local-project/topics/sensors --records 2000 --rate 50
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import sys
import time
from typing import List

SENSOR_IDS = [f"sensor-{i:03d}" for i in range(1, 21)]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Generate and publish IoT sensor logs.")
    p.add_argument("--output", help="Write records to this JSONL file.")
    p.add_argument("--topic", help="Pub/Sub topic to publish to (full name).")
    p.add_argument(
        "--project", default=os.environ.get("PUBSUB_PROJECT_ID", "local-project"),
    )
    p.add_argument("--records", type=int, default=1000)
    p.add_argument("--rate", type=float, default=0.0,
                   help="Messages per second when publishing (0 = as fast as possible).")
    p.add_argument("--mean", type=float, default=25.0)
    p.add_argument("--std", type=float, default=5.0)
    p.add_argument("--anomaly_ratio", type=float, default=0.02,
                   help="Fraction of readings >3 std devs from the mean.")
    p.add_argument("--invalid_ratio", type=float, default=0.005,
                   help="Fraction of messages that deliberately violate the schema.")
    p.add_argument("--seed", type=int, default=42)
    return p


def timestamp_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def gen_record(mean: float, std: float, anomaly: bool) -> dict:
    sensor = random.choice(SENSOR_IDS)
    if anomaly:
        # Pull the value well beyond the +/-3 std dev threshold.
        value = mean + (4.5 + 1.5 * random.random()) * std * random.choice((-1, 1))
    else:
        value = mean + random.gauss(0, std)
    return {
        "sensor_id": sensor,
        "device_id": f"device-{sensor}",
        "metric": "temp",
        "unit": "celsius",
        "timestamp": timestamp_now(),
        "temp": round(value, 3),
    }


def gen_invalid() -> bytes:
    """Several shapes of schema-invalid payloads."""
    kind = random.randint(0, 3)
    if kind == 0:
        return b"this is not json"
    if kind == 1:
        return json.dumps({"sensor_id": "sensor-001", "timestamp": timestamp_now()}).encode()
    if kind == 2:
        rec = gen_record(25.0, 5.0, False)
        rec["temp"] = "way-too-hot"  # wrong type
        return json.dumps(rec).encode()
    return json.dumps({"device_id": "device-orphan"}).encode()


def generate(records: int, mean: float, std: float, anomaly_ratio: float,
             invalid_ratio: float, seed: int) -> List[bytes]:
    random.seed(seed)
    payloads: List[bytes] = []
    for _ in range(records):
        if random.random() < invalid_ratio:
            payloads.append(gen_invalid())
        else:
            anomaly = random.random() < anomaly_ratio
            payloads.append(json.dumps(gen_record(mean, std, anomaly)).encode())
    random.shuffle(payloads)
    return payloads


def publish_batch(publisher, topic_path: str, payloads: List[bytes], rate: float) -> None:
    for payload in payloads:
        future = publisher.publish(topic_path, payload)
        future.add_done_callback(
            lambda f: f.result() if f.exception() is None else print(f.exception())
        )
        if rate > 0:
            time.sleep(1.0 / rate)


def main() -> int:
    args = build_parser().parse_args()
    if not args.output and not args.topic:
        print("Provide at least --output and/or --topic.", file=sys.stderr)
        return 2

    payloads = generate(
        args.records, args.mean, args.std, args.anomaly_ratio, args.invalid_ratio, args.seed
    )

    if args.output:
        os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as fh:
            for payload in payloads:
                fh.write(payload.decode("utf-8") + "\n")
        print(f"Wrote {len(payloads)} records to {args.output}")

    if args.topic:
        from google.cloud import pubsub_v1  # deferred import

        publisher = pubsub_v1.PublisherClient()
        topic_path = args.topic if args.topic.startswith("projects/") \
            else f"projects/{args.project}/topics/{args.topic}"
        print(f"Publishing {len(payloads)} messages to {topic_path} ...")
        publish_batch(publisher, topic_path, payloads, args.rate)
        # Give the async client a moment to flush before exit.
        time.sleep(2.0)

    return 0


if __name__ == "__main__":
    sys.exit(main())