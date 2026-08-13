"""Launch the streaming Dataflow job for the IoT sensor pipeline.

Reads cloud settings from environment variables / a local `.env` file
(see `.env.example`), then builds the full Dataflow command for you.

    python scripts/deploy_dataflow.py

Requirements before this will succeed:
  1. A billing account is linked to the project (GCP Console > Billing).
  2. `python scripts/setup_gcp.py` has been run (APIs, bucket, topics, dataset).
  3. Credentials: `gcloud auth application-default login`
     or GOOGLE_APPLICATION_CREDENTIALS=<path-to-service-account-key.json>.
"""

from __future__ import annotations

import os
import sys

# Make `beam` importable regardless of how this script is invoked.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

PROJECT_PLACEHOLDER = "YOUR_GCP_PROJECT_ID"


def load_dotenv(path: str = ".env") -> None:
    """Minimal .env loader (no third-party dependency)."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(
                key.strip(), value.strip().strip('"').strip("'")
            )


def check_placeholders() -> None:
    project = os.environ.get("GCP_PROJECT_ID", PROJECT_PLACEHOLDER)
    if not project or project == PROJECT_PLACEHOLDER:
        print(
            "WARNING: GCP_PROJECT_ID is still the placeholder. Copy .env.example "
            "to .env and fill in your real project id.",
            file=sys.stderr,
        )
    creds = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if creds and os.path.exists(creds):
        print(f"Using service-account key: {creds}")
    elif creds:
        print(f"WARNING: GOOGLE_APPLICATION_CREDENTIALS points to missing file: {creds}",
              file=sys.stderr)
    else:
        print("Using Application Default Credentials (gcloud auth application-default login).")


def build_argv() -> list:
    project = os.environ["GCP_PROJECT_ID"]
    region = os.environ.get("GCP_REGION", "us-central1")
    bucket = os.environ.get("GCP_BUCKET", f"{project}-dataflow")
    dataset = os.environ.get("GCP_DATASET", "sensor_dataset")
    sub = os.environ.get("GCP_SUBSCRIPTION", "sensors-sub")
    dlq_topic = os.environ.get("GCP_DLQ_TOPIC", "sensors_dlq")

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    argv = [
        "--mode=cloud",
        "--runner=DataflowRunner",
        f"--project={project}",
        f"--region={region}",
        "--streaming",
        "--no_wait_until_finish",
        f"--temp_location=gs://{bucket}/tmp",
        f"--staging_location=gs://{bucket}/staging",
        "--save_main_session",
        f"--setup_file={os.path.join(repo, 'setup.py')}",
        f"--requirements_file={os.path.join(repo, 'requirements-worker.txt')}",
        f"--input_subscription=projects/{project}/subscriptions/{sub}",
        f"--output_table={project}:{dataset}.sensors_ingest",
        "--dlq_mode=pubsub",
        f"--dlq_topic=projects/{project}/topics/{dlq_topic}",
        "--autoscaling_algorithm=THROUGHPUT_BASED",
        "--num_workers=1",
        "--max_num_workers=5",
        "--worker_machine_type=e2-medium",
        "--machine_type=e2-medium",
        "--disk_size_gb=30",
    ]

    # Optional: run workers as a dedicated service account (avoid default
    # compute SA permission issues in fresh projects). e.g. dataflow-runner@iotsen.iam.gserviceaccount.com
    runner_sa = os.environ.get("GCP_DATAFLOW_SA")
    if runner_sa:
        argv.append(f"--service_account_email={runner_sa}")

    # Optional: pin a specific Compute Engine zone (e.g. to dodge stockout in
    # the default zone or to match subnet locality).
    zone = os.environ.get("GCP_ZONE")
    if zone:
        argv.append(f"--zone={zone}")

    ml_history = os.environ.get("GCP_ML_HISTORY")
    if ml_history:
        argv += ["--use_ml", f"--ml_history={ml_history}"]

    vertex_endpoint = os.environ.get("GCP_VERTEX_ENDPOINT")
    if vertex_endpoint:
        argv += [
            "--use_ml",
            "--ml_method=vertex_ai",
            f"--vertex_endpoint={vertex_endpoint}",
            f"--vertex_location={os.environ.get('GCP_VERTEX_LOCATION', 'us-central1')}",
        ]
    return argv


def main() -> int:
    load_dotenv()
    check_placeholders()

    if os.environ.get("GCP_PROJECT_ID", PROJECT_PLACEHOLDER) == PROJECT_PLACEHOLDER:
        print(
            "Aborting: no real GCP_PROJECT_ID configured yet. "
            "Fill in .env first (see .env.example).",
            file=sys.stderr,
        )
        return 2

    from beam.pipeline import run_pipeline  # local import keeps --help fast

    argv = build_argv()
    print("Launching Dataflow job with:\n  python -m beam.pipeline " + " ".join(argv))
    run_pipeline(argv)
    print("Submitted. Track it in the console:")
    print("  https://console.cloud.google.com/dataflow/jobs?project="
          f"{os.environ['GCP_PROJECT_ID']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())