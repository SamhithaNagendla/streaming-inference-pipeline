from __future__ import annotations

from dataclasses import asdict
from datetime import UTC, datetime

from stream_inference.core import DriftMonitor, FeatureExtractor, TransactionEvent


class StreamingProcessor:
    def __init__(self, model, monitor: DriftMonitor, model_version: str = "v1"):
        self.model = model
        self.monitor = monitor
        self.model_version = model_version

    def process(self, event: TransactionEvent) -> dict[str, object]:
        features = FeatureExtractor.transform(event)
        probability = float(self.model.predict_proba([features])[0, 1])
        prediction = int(probability >= 0.5)
        result = {
            **asdict(event),
            "features": features,
            "fraud_probability": probability,
            "prediction": prediction,
            "drift_score": self.monitor.score(features),
            "drift_alert": self.monitor.is_drifted(features),
            "model_version": self.model_version,
            "processed_at": datetime.now(UTC).isoformat(),
        }
        if event.label is not None:
            result["correct"] = int(prediction == event.label)
        return result
