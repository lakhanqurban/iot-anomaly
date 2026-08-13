"""IoT sensor data processing pipeline.

Ingest  : Pub/Sub topic/subscription (cloud) or JSONL file (local).
Validate: schema check, bad records -> dead-letter.
Detect  : z-score anomaly detection (+ optional ML via Isolation Forest / Vertex AI).
Sink    : BigQuery (cloud) or JSONL file / stdout (local).

Usage
-----
Cloud (Dataflow):
    python -m beam.pipeline --mode=cloud --runner=DataflowRunner \
        --project=$PROJECT --region=us-central1 --streaming \
        --temp_location=gs://$BUCKET/tmp --save_main_session \
        --input_subscription=projects/$PROJECT/subscriptions/sensors-sub \
        --output_table=$PROJECT:sensor_dataset.sensors_ingest \
        --dlq_mode=pubsub --dlq_topic=projects/$PROJECT/topics/sensors_dlq \
        --autoscaling_algorithm=THROUGHPUT_BASED --max_num_workers=50

Local (DirectRunner, no GCP):
    python scripts/simulator.py --output data/sample_logs.jsonl --records 500
    python -m beam.pipeline --mode=local --sink=file --output_file=data/out.jsonl \
        --dlq_mode=file --dlq_file=data/dlq.jsonl --input_file=data/sample_logs.jsonl

The trivial reference implementation from the task brief:

    options = PipelineOptions(runner='DataflowRunner', project='my-project')
    with beam.Pipeline(options=options) as p:
        (p | 'ReadPubSub' >> beam.io.ReadFromPubSub(topic='...topics/sensors')
           | 'Process' >> beam.ParDo(ValidateAndDetect())
           | 'WriteBigQuery' >> beam.io.WriteToBigQuery('sensors_table'))

is generalized here while keeping the same shape.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import sys
from typing import Optional

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.io import BigQueryDisposition

from beam.anomaly_detection import ZScoreAnomalyDetector
from beam.config import (
    DEFAULT_SAMPLE_LOG_PATH,
    SensorPipelineOptions,
    env_project,
    get,
    load_per_sensor_stats,
    resolve_dlq_table,
    resolve_dlq_topic,
    resolve_input_subscription,
    resolve_output_table,
)
from beam.schema import BIGQUERY_SCHEMA, DLQ_SCHEMA, make_dlq_record, parse_record
from beam.vertex_ai_anomaly import build_ml_detector

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# DoFns
# --------------------------------------------------------------------------- #
class ParseAndValidate(beam.DoFn):
    """Parse raw JSON and enforce the schema. Tagged outputs: good / error."""

    def process(self, element):
        raw = element if isinstance(element, str) else element.decode("utf-8", "replace")
        record, errors = parse_record(raw)
        if errors:
            logger.error("Rejected message: %s %s", raw[:160], errors)
            yield pvalue.TaggedOutput("error", make_dlq_record(raw, errors, "schema"))
            return
        record["raw"] = raw
        yield record


class DetectAnomaly(beam.DoFn):
    """Attach z-score + anomaly flag (+ optional ML verdict). Tagged good/error."""

    def __init__(self, z_detector, ml_detector=None):
        self.z_detector = z_detector
        self.ml_detector = ml_detector

    def process(self, element):
        try:
            record = dict(element)
            self.z_detector.detect(record)
            if self.ml_detector is not None:
                is_ml_anomaly, ml_score = self.ml_detector.detect(record)
                record["ml_anomaly"] = is_ml_anomaly
                record["ml_score"] = ml_score
            logger.debug("sensor=%s temp=%s z=%s anomaly=%s",
                         record.get("sensor_id"), record.get("temp"),
                         record.get("z_score"), record.get("anomaly"))
            yield record
        except Exception as exc:  # noqa: BLE001 - DoFn exceptions hit the DLQ
            logger.error("Processing error: %s (%s)", element, exc, exc_info=True)
            yield pvalue.TaggedOutput(
                "error",
                make_dlq_record(
                    json.dumps(element, default=str),
                    [f"processing_error: {exc.__class__.__name__}: {exc}"],
                    "anomaly",
                ),
            )


class LogOnlySink(beam.DoFn):
    """Fallback sink that just logs records when no concrete sink is set."""

    def __init__(self, label: str = "sink"):
        self.label = label

    def process(self, element):
        logger.info("[%s] %s", self.label, json.dumps(element, default=str)[:500])
        yield element


# --------------------------------------------------------------------------- #
# Sinks
# --------------------------------------------------------------------------- #
def to_json_str(record) -> str:
    """Serialize a record dict to a single JSON line for file sinks / logs."""
    if isinstance(record, bytes):
        record = record.decode("utf-8", "replace")
    return json.dumps(record, default=str)


def make_dead_letter_write(conf) -> beam.PTransform:
    """Dead-letter sink for invalid data (always a single PTransform)."""
    dlq_topic = resolve_dlq_topic(conf)
    if conf.dlq_mode == "pubsub" and dlq_topic:
        return beam.io.WriteToPubSub(topic=dlq_topic)  # encoded upstream
    if conf.dlq_mode == "bigquery":
        return beam.io.WriteToBigQuery(
            resolve_dlq_table(conf),
            schema=DLQ_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )
    if conf.dlq_mode == "file" and conf.dlq_file:
        return beam.io.WriteToText(conf.dlq_file, shard_name_template="")
    return beam.ParDo(LogOnlySink("dead-letter"))


def make_main_write(conf) -> beam.PTransform:
    """Destination for validated/anomaly-flagged records (single PTransform)."""
    if conf.sink == "bigquery":
        return beam.io.WriteToBigQuery(
            resolve_output_table(conf),
            schema=BIGQUERY_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )
    if conf.sink == "file" and conf.output_file:
        return beam.io.WriteToText(conf.output_file, shard_name_template="")
    return beam.ParDo(LogOnlySink("valid-data"))


def apply_dead_letter(dlq_errors, conf) -> None:
    """Write invalid/failed records to the configured DLQ (queue, table or file)."""
    dlq_topic = resolve_dlq_topic(conf)
    if conf.dlq_mode == "pubsub" and dlq_topic:
        dlq_errors | "EncodeDLQ" >> beam.Map(
            lambda r: to_json_str(r).encode("utf-8")
        ) | "DeadLetterSink" >> make_dead_letter_write(conf)
    elif conf.dlq_mode == "file":
        serialized = dlq_errors | "SerializeDLQ" >> beam.Map(to_json_str)
        serialized | "DeadLetterSink" >> make_dead_letter_write(conf)
    else:
        dlq_errors | "DeadLetterSink" >> make_dead_letter_write(conf)


def apply_main_sink(records, conf) -> None:
    """Write valid records to the configured sink."""
    if conf.sink == "file":
        serialized = records | "SerializeMain" >> beam.Map(to_json_str)
        serialized | "MainSink" >> make_main_write(conf)
    else:
        records | "MainSink" >> make_main_write(conf)


# --------------------------------------------------------------------------- #
# Pipeline assembly
# --------------------------------------------------------------------------- #
def build_pipeline(p: beam.Pipeline, conf: SensorPipelineOptions) -> None:
    """Attach the full graph to an existing Beam Pipeline instance."""
    per_sensor = load_per_sensor_stats(conf.sensor_stats)
    z_detector = ZScoreAnomalyDetector(
        metric_field=conf.metric_field,
        mean=conf.mean,
        std=conf.std,
        threshold=conf.z_threshold,
        per_sensor_stats=per_sensor,
    )
    ml_detector = build_ml_detector(conf)

    if conf.mode == "cloud":
        subscription = resolve_input_subscription(conf)
        if subscription:
            source = beam.io.ReadFromPubSub(subscription=subscription)
        elif conf.input_topic:
            source = beam.io.ReadFromPubSub(topic=conf.input_topic)
        else:
            raise SystemExit(
                "cloud mode needs --input_subscription (or GCP_SUBSCRIPTION env)"
                " or --input_topic"
            )
    else:
        source = beam.io.ReadFromText(conf.input_file or DEFAULT_SAMPLE_LOG_PATH)

    logger.info(
        "Running in project=%s region=%s",
        env_project(conf),
        get(conf, "region") or "unset",
    )

    parsed = (
        p
        | "ReadSensorLogs" >> source
        | "ValidateSchema" >> beam.ParDo(ParseAndValidate()).with_outputs("error", main="good")
    )
    detected = (
        parsed.good
        | "DetectAnomaly" >> beam.ParDo(DetectAnomaly(z_detector, ml_detector)).with_outputs(
            "error", main="good"
        )
    )

    dlq_errors = (parsed.error, detected.error) | "MergeDeadLetters" >> beam.Flatten()
    apply_dead_letter(dlq_errors, conf)
    apply_main_sink(detected.good, conf)


def run_pipeline(argv: Optional[list] = None) -> None:
    """Build and execute the pipeline. ``argv`` must already exclude the script name."""
    conf = SensorPipelineOptions(argv)
    with beam.Pipeline(options=conf) as p:
        build_pipeline(p, conf)


def main(argv: Optional[list] = None) -> None:
    if argv is None:
        argv = sys.argv[1:]
    run_pipeline(argv)


if __name__ == "__main__":
    main()