"""Idempotently provision all GCP resources used by the IoT pipeline.

Uses Application Default Credentials (no gcloud required):

    python scripts/setup_gcp.py --project iot-sensor-505315

Creates / enables:
  * Cloud APIs: pubsub, dataflow, bigquery, storage, compute, aiplatform
  * GCS bucket            gs://<project>-dataflow        (Dataflow staging)
  * Pub/Sub topic         projects/<project>/topics/sensors
  * Pub/Sub sub           projects/<project>/subscriptions/sensors-sub
  * Pub/Sub DLQ topic     projects/<project>/topics/sensors_dlq
  * BigQuery dataset      sensor_dataset                 (tables auto-created)
"""

from __future__ import annotations

import argparse
import os
import sys
import time

PROJECT = os.environ.get("GCP_PROJECT_ID", "iot-sensor-505315")
REGION = os.environ.get("GCP_REGION", "us-central1")


def load_dotenv(path: str = ".env") -> None:
    """Minimal .env loader (no third-party dependency)."""
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))

APIS = [
    "pubsub.googleapis.com",
    "dataflow.googleapis.com",
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "compute.googleapis.com",
    "aiplatform.googleapis.com",
]


def enable_apis(project: str) -> None:
    from google.api_core.exceptions import FailedPrecondition, NotFound, PermissionDenied
    from google.cloud import service_usage_v1

    client = service_usage_v1.ServiceUsageClient()
    parent = f"projects/{project}"
    for api in APIS:
        name = f"{parent}/services/{api}"
        try:
            operation = client.enable_service(request={"name": name})
            operation.result(timeout=180)
            print(f"Enabled {api}")
        except (FailedPrecondition, NotFound, PermissionDenied) as exc:
            print(f"{api}: {exc} (may already be enabled - continuing)")


def create_bucket(name: str, project: str, region: str) -> None:
    from google.api_core.exceptions import Conflict
    from google.cloud import storage

    client = storage.Client(project=project)
    bucket = client.bucket(name)
    try:
        bucket.create(location=region)
        print(f"Created bucket gs://{name}")
    except Conflict:
        print(f"Bucket gs://{name} already exists")


def create_pubsub(project: str, topic: str, subscription: str, dlq_topic: str) -> None:
    from google.api_core.exceptions import AlreadyExists
    from google.cloud import pubsub_v1

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()

    for t, label in ((topic, "topic"), (dlq_topic, "DLQ topic")):
        path = f"projects/{project}/topics/{t}"
        try:
            publisher.create_topic(request={"name": path})
            print(f"Created {label} {path}")
        except AlreadyExists:
            print(f"{label} {path} already exists")

    sub_path = f"projects/{project}/subscriptions/{subscription}"
    try:
        subscriber.create_subscription(
            request={
                "name": sub_path,
                "topic": f"projects/{project}/topics/{topic}",
                "ack_deadline_seconds": 60,
            }
        )
        print(f"Created subscription {sub_path}")
    except AlreadyExists:
        print(f"Subscription {sub_path} already exists")


def create_dataset(project: str, dataset: str, region: str) -> None:
    from google.api_core.exceptions import Conflict
    from google.cloud import bigquery

    client = bigquery.Client(project=project)
    try:
        ds = client.create_dataset(f"{project}.{dataset}", exists_ok=False, timeout=120)
        client.update_dataset(ds, ["location"])  # ensure region matches
        print(f"Created dataset {project}.{dataset} in {region}")
    except Conflict:
        print(f"Dataset {project}.{dataset} already exists")


def main() -> int:
    load_dotenv()
    project = os.environ.get("GCP_PROJECT_ID", PROJECT)
    region = os.environ.get("GCP_REGION", REGION)
    if project == "YOUR_GCP_PROJECT_ID":
        print(
            "WARNING: GCP_PROJECT_ID is still the placeholder. Copy .env.example "
            "to .env (or set GCP_PROJECT_ID) before running.",
            file=sys.stderr,
        )
        return 2

    creds = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if creds and not os.path.exists(creds):
        print(
            f"WARNING: GOOGLE_APPLICATION_CREDENTIALS points to a missing file: {creds}",
            file=sys.stderr,
        )
        return 2
    print(
        "Note: the project must have a linked billing account for Dataflow / "
        "BigQuery / Storage. See GCP Console > Billing if you hit 'billing "
        "account ... disabled in state absent'.",
        file=sys.stderr,
    )

    parser = argparse.ArgumentParser(description="Provision IoT pipeline GCP resources.")
    parser.add_argument("--project", default=project)
    parser.add_argument("--region", default=region)
    parser.add_argument("--bucket", default=None)
    parser.add_argument("--topic", default="sensors")
    parser.add_argument("--subscription", default="sensors-sub")
    parser.add_argument("--dlq_topic", default="sensors_dlq")
    parser.add_argument("--dataset", default="sensor_dataset")
    parser.add_argument("--skip-apis", action="store_true")
    args = parser.parse_args()

    bucket = args.bucket or f"{args.project}-dataflow"

    print(f"Provisioning resources for project={args.project} region={args.region}")
    if not args.skip_apis:
        print("Enabling APIs (this can take a couple of minutes) ...")
        enable_apis(args.project)
    create_bucket(bucket, args.project, args.region)
    create_pubsub(args.project, args.topic, args.subscription, args.dlq_topic)
    create_dataset(args.project, args.dataset, args.region)
    print("Done. Resources ready.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())