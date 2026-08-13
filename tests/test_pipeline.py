"""End-to-end pipeline tests using the local DirectRunner with file sinks.

These exercise ingestion (file), schema validation, z-score anomaly detection,
optional ML (Isolation Forest) and the dead-letter queue - all without a
running GCP project.
"""

from __future__ import annotations

import json

from beam.pipeline import run_pipeline


def _write_jsonl(path, lines):
    with open(path, "w", encoding="utf-8") as fh:
        for line in lines:
            fh.write(line + "\n")


def _read_jsonl_lines(path):
    with open(path, encoding="utf-8") as fh:
        return [line for line in fh if line.strip()]


def _make_args(tmp_path, *extra):
    input_file = tmp_path / "sample_logs.jsonl"
    output_file = tmp_path / "out.jsonl"
    dlq_file = tmp_path / "dlq.jsonl"
    args = [
        "--mode=local",
        "--runner=DirectRunner",
        f"--input_file={input_file}",
        f"--output_file={output_file}",
        f"--dlq_file={dlq_file}",
        "--dlq_mode=file",
        "--sink=file",
        "--mean=25",
        "--std=5",
        "--z_threshold=3",
    ]
    args.extend(extra)
    return input_file, output_file, dlq_file, args


def test_local_pipeline_validates_flags_anomalies_and_dlq(tmp_path):
    input_file, output_file, dlq_file, args = _make_args(tmp_path)

    _write_jsonl(input_file, [
        # 1: valid normal reading
        json.dumps({"sensor_id": "sensor-001", "timestamp": "2026-08-12T10:00:00Z",
                    "temp": 25.4, "unit": "celsius", "metric": "temp"}),
        # 2: valid, clear anomaly (mean 25, std 5 -> 41.5 is 3.3 std)
        json.dumps({"sensor_id": "sensor-002", "timestamp": "2026-08-12T10:00:01Z",
                    "temp": 41.5, "unit": "celsius", "metric": "temp"}),
        # 3: valid, negative anomaly
        json.dumps({"sensor_id": "sensor-003", "timestamp": "2026-08-12T10:00:02Z",
                    "temp": 5.0, "unit": "celsius", "metric": "temp"}),
        # 4: invalid JSON -> DLQ
        "this-is-not-json",
        # 5: missing required field -> DLQ
        json.dumps({"sensor_id": "sensor-004", "timestamp": "2026-08-12T10:00:03Z"}),
        # 6: wrong type -> DLQ
        json.dumps({"sensor_id": "sensor-005", "timestamp": "2026-08-12T10:00:04Z",
                    "temp": "way-too-hot"}),
    ])

    run_pipeline(args)

    main_rows = [json.loads(line) for line in _read_jsonl_lines(output_file)]
    dlq_rows = [json.loads(line) for line in _read_jsonl_lines(dlq_file)]

    assert len(main_rows) == 3
    by_sensor = {row["sensor_id"]: row for row in main_rows}
    assert by_sensor["sensor-001"]["anomaly"] is False
    assert by_sensor["sensor-002"]["anomaly"] is True
    assert by_sensor["sensor-003"]["anomaly"] is True
    assert all("z_score" in row for row in main_rows)

    assert len(dlq_rows) == 3
    stages = {row["stage"] for row in dlq_rows}
    assert stages == {"schema"}
    all_errors = [e for row in dlq_rows for e in row["errors"]]
    assert any("invalid_json" in e for e in all_errors)
    assert any("missing_field: temp" in e for e in all_errors)
    assert any("bad_type: temp" in e for e in all_errors)


def test_local_pipeline_with_ml_isolation_forest(tmp_path):
    history = tmp_path / "history.jsonl"
    with open(history, "w", encoding="utf-8") as fh:
        for i in range(300):
            fh.write(json.dumps({"temp": 25 + (i % 300) / 10.0}) + "\n")

    input_file, output_file, dlq_file, args = _make_args(
        tmp_path,
        "--use_ml",
        f"--ml_history={history}",
    )
    _write_jsonl(input_file, [
        json.dumps({"sensor_id": "sensor-001", "timestamp": "2026-08-12T10:00:00Z",
                    "temp": 25.5, "unit": "celsius", "metric": "temp"}),
        json.dumps({"sensor_id": "sensor-002", "timestamp": "2026-08-12T10:00:00Z",
                    "temp": 41.5, "unit": "celsius", "metric": "temp"}),
        json.dumps({"sensor_id": "sensor-003", "timestamp": "2026-08-12T10:00:00Z",
                    "temp": 95.0, "unit": "celsius", "metric": "temp"}),
    ])

    run_pipeline(args)

    rows = [json.loads(line) for line in _read_jsonl_lines(output_file)]
    by_sensor = {row["sensor_id"]: row for row in rows}
    assert by_sensor["sensor-003"]["ml_anomaly"] is True
    assert by_sensor["sensor-001"]["ml_anomaly"] is False
    assert "ml_score" in by_sensor["sensor-001"]