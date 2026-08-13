"""Unit tests for schema validation rules."""

import pytest

from beam.schema import parse_record, validate_schema


def valid_payload(**overrides):
    payload = {
        "sensor_id": "sensor-001",
        "timestamp": "2026-08-12T10:00:00+00:00",
        "temp": 24.5,
        "device_id": "device-sensor-001",
        "unit": "celsius",
        "metric": "temp",
    }
    payload.update(overrides)
    return payload


class TestSchema:
    def test_valid_record_passes(self):
        assert validate_schema(valid_payload()) == []

    def test_missing_sensor_id(self):
        errors = validate_schema({k: v for k, v in valid_payload().items() if k != "sensor_id"})
        assert "missing_field: sensor_id" in errors

    def test_missing_temp(self):
        errors = validate_schema({k: v for k, v in valid_payload().items() if k != "temp"})
        assert "missing_field: temp" in errors

    def test_wrong_type(self):
        errors = validate_schema(valid_payload(temp="hot"))
        assert any("bad_type: temp" in e for e in errors)

    def test_bool_is_not_a_valid_number(self):
        errors = validate_schema(valid_payload(temp=True))
        assert any("bad_type: temp" in e for e in errors)

    def test_bad_timestamp_format(self):
        errors = validate_schema(valid_payload(timestamp="yesterday"))
        assert "bad_format: timestamp" in errors

    def test_z_iso_timestamp_accepted(self):
        assert validate_schema(valid_payload(timestamp="2026-08-12T10:00:00Z")) == []

    def test_invalid_json(self):
        record, errors = parse_record("not json at all")
        assert record is None
        assert errors[0].startswith("invalid_json")

    def test_valid_json(self):
        record, errors = parse_record(
            '{"sensor_id": "sensor-002", "timestamp": "2026-08-12T10:00:00Z", "temp": 30}'
        )
        assert errors == []
        assert record["sensor_id"] == "sensor-002"