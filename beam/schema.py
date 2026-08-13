"""Schema definition, validation and BigQuery table schemas.

Records are streamed as raw JSON over Pub/Sub and validated here before they
reach the anomaly-detection stage or the dead-letter queue.
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Any, Dict, List, Optional, Tuple

LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"

# Required fields and their expected JSON-native types.
# bool is excluded explicitly because isinstance(True, int) is True.
REQUIRED_FIELDS: List[Tuple[str, Tuple[type, ...]]] = [
    ("sensor_id", (str,)),
    ("timestamp", (str,)),
    ("temp", (int, float)),
]

# Accepted but optional metadata fields (values are kept as-is).
OPTIONAL_FIELDS = ("device_id", "unit", "metric")

BIGQUERY_SCHEMA = {
    "fields": [
        {"name": "sensor_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "timestamp", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "temp", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "device_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "unit", "type": "STRING", "mode": "NULLABLE"},
        {"name": "metric", "type": "STRING", "mode": "NULLABLE"},
        {"name": "z_score", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "anomaly", "type": "BOOL", "mode": "NULLABLE"},
        {"name": "ml_anomaly", "type": "BOOL", "mode": "NULLABLE"},
        {"name": "ml_score", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "raw", "type": "STRING", "mode": "NULLABLE"},
    ]
}

DLQ_SCHEMA = {
    "fields": [
        {"name": "raw", "type": "STRING", "mode": "NULLABLE"},
        {"name": "errors", "type": "STRING", "mode": "REPEATED"},
        {"name": "stage", "type": "STRING", "mode": "NULLABLE"},
        {"name": "timestamp", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}


def parse_record(raw: str) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    """Return (record, errors). ``record`` is None when parsing fails."""
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, ValueError) as exc:
        return None, [f"invalid_json: {exc}"]
    if not isinstance(data, dict):
        return data if isinstance(data, dict) else None, ["payload_not_object"]
    errors = validate_schema(data)
    return data, errors


def validate_schema(record: Dict[str, Any]) -> List[str]:
    """Check required fields and types. Returns a list of error strings."""
    errors: List[str] = []

    for field, expected in REQUIRED_FIELDS:
        if field not in record:
            errors.append(f"missing_field: {field}")
            continue
        value = record[field]
        if isinstance(value, bool) or not isinstance(value, expected):
            errors.append(f"bad_type: {field} expected {expected}")

    ts = record.get("timestamp")
    if isinstance(ts, str) and not _is_iso_timestamp(ts):
        errors.append("bad_format: timestamp")

    if isinstance(record.get("temp"), bool):
        errors.append("bad_type: temp cannot be boolean")

    return errors


def _is_iso_timestamp(value: str) -> bool:
    try:
        dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def make_dlq_record(
    raw: str, errors: List[str], stage: str = "schema"
) -> Dict[str, Any]:
    """Build the normalized dead-letter payload consumed by every DLQ sink."""
    return {
        "raw": raw,
        "errors": errors,
        "stage": stage,
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
    }