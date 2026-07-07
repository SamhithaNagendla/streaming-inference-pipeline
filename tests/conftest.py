from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from stream_inference.api import create_app, get_processor
from stream_inference.core import DriftMonitor
from stream_inference.modeling import train_and_save
from stream_inference.processor import StreamingProcessor


@pytest.fixture
def processor(tmp_path: Path):
    model, baseline = train_and_save(tmp_path / "model.joblib", tmp_path / "baseline.json")
    return StreamingProcessor(model, DriftMonitor(baseline["mean"], baseline["std"]))


@pytest.fixture
def api_client(processor):
    app = create_app()
    app.dependency_overrides[get_processor] = lambda: processor
    with TestClient(app) as client:
        yield client
