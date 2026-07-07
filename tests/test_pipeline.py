from pathlib import Path

from stream_inference.core import DriftMonitor, FeatureExtractor, TransactionEvent
from stream_inference.modeling import load_artifacts, train_and_save
from stream_inference.processor import StreamingProcessor
from stream_inference.spark_job import process_records


def test_features_are_bounded() -> None:
    features = FeatureExtractor.transform(TransactionEvent("1", 100, 23, 5000))
    assert features[1] == 1 and features[2] == 1


def test_model_artifacts_and_prediction(tmp_path: Path) -> None:
    train_and_save(tmp_path / "model.joblib", tmp_path / "baseline.json")
    model, baseline = load_artifacts(tmp_path / "model.joblib", tmp_path / "baseline.json")
    output = StreamingProcessor(model, DriftMonitor(baseline["mean"], baseline["std"])).process(
        TransactionEvent("1", 100, 12, 100)
    )
    assert 0 <= output["fraud_probability"] <= 1
    assert baseline["validation_accuracy"] > 0.7


def test_drift_monitor_flags_extreme() -> None:
    monitor = DriftMonitor([0, 0, 0], [1, 1, 1], threshold=2)
    assert monitor.is_drifted([10, 10, 10])
    assert not monitor.is_drifted([0.1, 0.1, 0.1])


def test_batch_processing_creates_drift_and_accuracy_metrics(processor) -> None:
    records = [
        {"event_id": "a", "amount": 10, "hour": 2, "account_age_days": 500, "label": 0},
        {"event_id": "b", "amount": 100000, "hour": 23, "account_age_days": 1, "label": 1},
    ]
    predictions, metrics = process_records(records, processor)
    assert len(predictions) == 2
    assert metrics[0]["batch_size"] == 2
    assert metrics[0]["labeled_count"] == 2
    assert 0 <= metrics[0]["rolling_accuracy"] <= 1
