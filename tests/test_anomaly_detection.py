"""Unit tests for the z-score and ML anomaly detection backends."""


def make_record(temp, sensor_id="sensor-001"):
    return {
        "sensor_id": sensor_id,
        "device_id": f"device-{sensor_id}",
        "timestamp": "2026-08-12T10:00:00Z",
        "temp": temp,
        "unit": "celsius",
    }


class TestZScore:
    def test_normal_reading_not_flagged(self):
        from beam.anomaly_detection import ZScoreAnomalyDetector

        det = ZScoreAnomalyDetector(mean=25.0, std=5.0, threshold=3.0)
        rec = det.detect(make_record(25.6))
        assert rec["anomaly"] is False
        assert rec["z_score"] == round((25.6 - 25.0) / 5.0, 6)

    def test_reading_past_three_std_flagged(self):
        from beam.anomaly_detection import ZScoreAnomalyDetector

        det = ZScoreAnomalyDetector(mean=25.0, std=5.0, threshold=3.0)
        assert det.detect(make_record(25.0 + 3.05 * 5.0))["anomaly"] is True
        assert det.detect(make_record(25.0 - 3.4 * 5.0))["anomaly"] is True

    def test_exactly_three_std_is_not_flagged(self):
        from beam.anomaly_detection import ZScoreAnomalyDetector

        det = ZScoreAnomalyDetector(mean=25.0, std=5.0, threshold=3.0)
        assert det.detect(make_record(25.0 + 3.0 * 5.0))["anomaly"] is False

    def test_per_sensor_statistics_override_global(self):
        from beam.anomaly_detection import ZScoreAnomalyDetector

        per_sensor = {
            "sensor-001": (25.0, 0.5),   # tighter std than the global baseline
            "sensor-003": (60.0, 1.0),   # sensor that normally runs hot
        }
        det = ZScoreAnomalyDetector(
            mean=25.0, std=5.0, threshold=3.0, per_sensor_stats=per_sensor
        )
        # 28 is 0.6 sigma globally but 6 sigma for this tight-std sensor.
        assert det.detect(make_record(28.0, sensor_id="sensor-001"))["anomaly"] is True
        # 60 is 7 sigma above the global mean, yet normal for sensor-003.
        assert det.detect(make_record(60.0, sensor_id="sensor-003"))["anomaly"] is False
        # Unknown sensor falls back to the global baseline.
        assert det.detect(make_record(60.0, sensor_id="sensor-999"))["anomaly"] is True


class TestIsolationForest:
    def test_detects_injected_outliers(self, tmp_path):
        import json

        from beam.vertex_ai_anomaly import IsolationForestDetector

        history = tmp_path / "history.jsonl"
        with open(history, "w", encoding="utf-8") as fh:
            for i in range(400):
                temp = 25 + (i % 355) / 10.0 if i < 400 else 0.0
                fh.write(json.dumps({"temp": temp, "sensor_id": "sensor-001"}) + "\n")

        det = IsolationForestDetector(contamination=0.01).fit_from_jsonl([str(history)])
        is_anomaly, score = det.detect({"temp": 25.5})
        assert is_anomaly is False
        assert isinstance(score, float)

        is_anomaly, _ = det.detect({"temp": 95.0})
        assert is_anomaly is True

    def test_unfitted_detector_fail_open(self):
        from beam.vertex_ai_anomaly import IsolationForestDetector

        det = IsolationForestDetector()
        assert det.detect({"temp": 999.0}) == (False, None)


class TestBuilder:
    def test_ml_disabled_returns_none(self):
        import argparse

        from beam.config import SensorPipelineOptions
        from beam.vertex_ai_anomaly import build_ml_detector

        conf = SensorPipelineOptions(["--mode=local"])
        assert build_ml_detector(conf) is None

    def test_vertex_ai_detector_when_configured(self):
        from beam.config import SensorPipelineOptions
        from beam.vertex_ai_anomaly import build_ml_detector, VertexAIDetector

        conf = SensorPipelineOptions(
            ["--use_ml", "--ml_method=vertex_ai",
             "--vertex_endpoint=projects/p/locations/us-central1/endpoints/123"]
        )
        detector = build_ml_detector(conf)
        assert isinstance(detector, VertexAIDetector)