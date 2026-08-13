"""ML anomaly detection backends (the innovative layer).

Two interchangeable backends are provided:

* :class:`IsolationForestDetector` - an offline Isolation Forest trained on
  historical readings and run at the edge / local workers.
* :class:`VertexAIDetector` - a served model hosted on Vertex AI, called
  through the AI Platform SDK.

Both expose ``detect(record) -> (is_anomaly, score)`` and are deliberately
*fail-open*: if the external service is unreachable the record is still
processed with the statistical detector, and a warning is logged.
"""

from __future__ import annotations

import json
import logging
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


class IsolationForestDetector:
    """Isolation-Forest based detector trained from historical JSONL files."""

    def __init__(
        self,
        metric_field: str = "temp",
        contamination: float = 0.01,
        random_state: int = 42,
    ):
        self.metric_field = metric_field
        self.contamination = contamination
        self.random_state = random_state
        self._model = None

    def fit_from_jsonl(self, paths: List[str]) -> "IsolationForestDetector":
        """Train on comma separated JSONL history files (one record per line)."""
        from sklearn.ensemble import IsolationForest  # deferred import (heavy)

        rows: List[Dict] = []
        for path in paths:
            with open(path, encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rows.append(json.loads(line))
                    except json.JSONDecodeError as exc:
                        logger.warning("Skipping malformed history line in %s: %s", path, exc)

        if not rows:
            raise ValueError("No usable history to train the Isolation Forest model.")

        features = [
            [float(row[self.metric_field])]
            for row in rows
            if isinstance(row, dict) and self.metric_field in row
        ]
        model = IsolationForest(
            contamination=self.contamination,
            random_state=self.random_state,
            n_jobs=1,
        ).fit(features)
        self._model = model
        logger.info("Trained Isolation Forest on %d historical readings.", len(features))
        return self

    def detect(self, record: Dict) -> Tuple[bool, Optional[float]]:
        if self._model is None:
            return False, None
        value = [[float(record[self.metric_field])]]
        label = int(self._model.predict(value)[0])
        score = round(float(self._model.score_samples(value)[0]), 6)
        # IsolationForest predicts -1 for outliers, 1 for inliers.
        return label == -1, score


class VertexAIDetector:
    """Calls a model served on Vertex AI (e.g. a trained Isolation Forest)."""

    def __init__(
        self,
        endpoint_name: str,
        location: str = "us-central1",
        project: Optional[str] = None,
        metric_field: str = "temp",
    ):
        self.endpoint_name = endpoint_name
        self.location = location
        self.project = project
        self.metric_field = metric_field
        self._endpoint = None

    def _client(self):
        if self._endpoint is None:
            from google.cloud import aiplatform  # deferred import

            kwargs = {"location": self.location}
            if self.project:
                kwargs["project"] = self.project
            aiplatform.init(**kwargs)
            self._endpoint = aiplatform.Endpoint(self.endpoint_name)
        return self._endpoint

    def detect(self, record: Dict) -> Tuple[bool, Optional[float]]:
        try:
            instances = [{self.metric_field: float(record[self.metric_field])}]
            prediction = self._client().predict(instances=instances).predictions[0]
            label = prediction[0] if isinstance(prediction, (list, tuple)) else prediction
            # Served sklearn Isolation Forest emits -1 for outliers.
            return label == -1, None
        except Exception as exc:  # fail-open, statistical path still runs
            logger.warning(
                "Vertex AI prediction unavailable (%s); falling back to z-score only.",
                exc,
            )
            return False, None


def build_ml_detector(conf) -> Optional[object]:
    """Instantiate the ML backend selected on the command line (or None)."""
    from beam.config import get

    if not conf.use_ml:
        return None
    metric_field = conf.metric_field

    if conf.ml_method == "vertex_ai" and conf.vertex_endpoint:
        return VertexAIDetector(
            endpoint_name=conf.vertex_endpoint,
            location=conf.vertex_location,
            project=get(conf, "project"),
            metric_field=metric_field,
        )

    detector = IsolationForestDetector(
        metric_field=metric_field, contamination=conf.ml_contamination
    )
    if conf.ml_history:
        paths = [p.strip() for p in conf.ml_history.split(",") if p.strip()]
        detector.fit_from_jsonl(paths)
    else:
        logger.warning("--use_ml without --ml_history: ML flag will be off until trained.")
    return detector