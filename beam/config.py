"""Pipeline configuration and environment helpers.

Custom flags are registered here; standard Beam/Dataflow flags such as
``--runner``, ``--project``, ``--region``, ``--streaming``,
``--temp_location``, ``--max_num_workers``, ``--autoscaling_algorithm``,
``--save_main_session`` etc. keep working out-of-the-box.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Dict, Optional, Tuple

from apache_beam.options.pipeline_options import PipelineOptions

DEFAULT_MEAN = 25.0
DEFAULT_STD = 5.0
DEFAULT_Z_THRESHOLD = 3.0
DEFAULT_METRIC_FIELD = "temp"
DEFAULT_SAMPLE_LOG_PATH = "data/sample_logs.jsonl"

logger = logging.getLogger(__name__)


class SensorPipelineOptions(PipelineOptions):
    """Custom options shared by the pipeline and the local tooling."""

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--mode",
            default="cloud",
            choices=("cloud", "local"),
            help="cloud: Pub/Sub -> BigQuery. local: file -> file (no GCP needed).",
        )
        parser.add_argument("--input_topic", default=None, help="Pub/Sub topic to read from.")
        parser.add_argument(
            "--input_subscription", default=None, help="Pub/Sub subscription to read from."
        )
        parser.add_argument("--input_file", default=None, help="JSONL file to read in local mode.")
        parser.add_argument(
            "--sink",
            default="bigquery",
            choices=("bigquery", "file", "print"),
            help="Where valid records are written.",
        )
        parser.add_argument("--output_table", default=None, help="BigQuery table for valid data.")
        parser.add_argument("--output_file", default=None, help="JSONL file sink in local mode.")
        parser.add_argument(
            "--dlq_mode",
            default="pubsub",
            choices=("pubsub", "bigquery", "file", "log"),
            help="Dead-letter sink for invalid / failed records.",
        )
        parser.add_argument("--dlq_topic", default=None, help="Pub/Sub dead-letter topic.")
        parser.add_argument("--dlq_table", default=None, help="BigQuery dead-letter table.")
        parser.add_argument("--dlq_file", default=None, help="JSONL dead-letter file in local mode.")
        parser.add_argument("--metric_field", default=DEFAULT_METRIC_FIELD)
        parser.add_argument("--mean", type=float, default=DEFAULT_MEAN)
        parser.add_argument("--std", type=float, default=DEFAULT_STD)
        parser.add_argument("--z_threshold", type=float, default=DEFAULT_Z_THRESHOLD)
        parser.add_argument(
            "--sensor_stats",
            default=None,
            help="JSON file mapping sensor_id -> {mean, std} (historical statistics).",
        )
        parser.add_argument("--use_ml", action="store_true", default=False)
        parser.add_argument(
            "--ml_method",
            default="isolation_forest",
            choices=("isolation_forest", "vertex_ai"),
            help="ML anomaly detection backend (innovation).",
        )
        parser.add_argument(
            "--ml_history",
            default=None,
            help="Comma separated JSONL files with historical readings for training.",
        )
        parser.add_argument("--ml_contamination", type=float, default=0.01)
        parser.add_argument("--vertex_endpoint", default=None, help="Full Vertex AI endpoint name.")
        parser.add_argument("--vertex_location", default="us-central1")


def get(conf: PipelineOptions, key: str, default=None):
    """Read any (custom or standard) option by name."""
    return conf.get_all_options().get(key, default)


def env(key: str, default=None):
    """Read an environment variable (populated from `.env` if loaded)."""
    return os.environ.get(key, default)


def env_project(conf) -> str:
    """Project id: --project flag > GCP_PROJECT_ID env > placeholder."""
    return get(conf, "project") or env(
        "GCP_PROJECT_ID", "YOUR_GCP_PROJECT_ID"
    )


def env_region(conf) -> str:
    """Dataflow region: --region flag > GCP_REGION env > us-central1."""
    return get(conf, "region") or env("GCP_REGION", "us-central1")


def resolve_input_subscription(conf) -> Optional[str]:
    """Full subscription path from --input_subscription, GCP_SUBSCRIPTION or default."""
    if conf.input_subscription:
        return conf.input_subscription
    sub = env("GCP_SUBSCRIPTION") or "sensors-sub"
    return f"projects/{env_project(conf)}/subscriptions/{sub}"


def resolve_output_table(conf) -> str:
    """BigQuery destination: --output_table or <project>:<dataset>.sensors_ingest."""
    if conf.output_table:
        return conf.output_table
    dataset = env("GCP_DATASET", "sensor_dataset")
    return f"{env_project(conf)}:{dataset}.sensors_ingest"


def resolve_dlq_topic(conf) -> Optional[str]:
    """DLQ topic path from --dlq_topic, GCP_DLQ_TOPIC or default."""
    if conf.dlq_topic:
        return conf.dlq_topic
    topic = env("GCP_DLQ_TOPIC") or "sensors_dlq"
    return f"projects/{env_project(conf)}/topics/{topic}"


def resolve_dlq_table(conf) -> str:
    """BigQuery DLQ destination or <project>:<dataset>.sensors_dlq."""
    if conf.dlq_table:
        return conf.dlq_table
    dataset = env("GCP_DATASET", "sensor_dataset")
    return f"{env_project(conf)}:{dataset}.sensors_dlq"


def load_per_sensor_stats(path: Optional[str]) -> Dict[str, Tuple[float, float]]:
    """Load historical mean/std per sensor for contextual z-scores.

    File format: {"sensor-001": {"mean": 24.9, "std": 4.7}, ...}
    """
    if not path:
        return {}
    if not os.path.exists(path):
        logger.warning("--sensor_stats file not found, ignoring: %s", path)
        return {}
    with open(path, encoding="utf-8") as fh:
        raw = json.load(fh)
    stats: Dict[str, Tuple[float, float]] = {}
    for sensor_id, spec in raw.items():
        mean = float(spec.get("mean", DEFAULT_MEAN))
        std = float(spec.get("std", DEFAULT_STD))
        if std and std > 0:
            stats[str(sensor_id)] = (mean, std)
    logger.info("Loaded per-sensor stats for %d sensors", len(stats))
    return stats