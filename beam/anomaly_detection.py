"""Statistical anomaly detection (z-score) on streaming sensor values.

A reading is flagged when |z| > threshold where
``z = (value - mean) / std``. Per-sensor historical statistics can be
supplied so that each sensor is compared against its own baseline.
"""

from __future__ import annotations

import logging
from typing import Dict, Optional, Tuple

logger = logging.getLogger(__name__)


class ZScoreAnomalyDetector:
    """Computes z-scores against a reference mean/std (per sensor when known)."""

    def __init__(
        self,
        metric_field: str = "temp",
        mean: float = 25.0,
        std: float = 5.0,
        threshold: float = 3.0,
        per_sensor_stats: Optional[Dict[str, Tuple[float, float]]] = None,
    ):
        self.metric_field = metric_field
        self.mean = mean
        self.std = std
        self.threshold = threshold
        self.per_sensor_stats = per_sensor_stats or {}

    def detect(self, record: Dict) -> Dict:
        """Attach ``z_score`` and ``anomaly`` to the record and return it."""
        mean, std = self.mean, self.std
        sensor_id = record.get("sensor_id")
        if sensor_id in self.per_sensor_stats:
            sensor_mean, sensor_std = self.per_sensor_stats[sensor_id]
            if sensor_std and sensor_std > 0:
                mean, std = sensor_mean, sensor_std

        value = float(record[self.metric_field])
        z = (value - mean) / std if std else 0.0

        record["z_score"] = round(z, 6)
        record["anomaly"] = abs(z) > self.threshold
        return record