from __future__ import annotations

from functools import lru_cache
from typing import Annotated

from fastapi import Depends, FastAPI
from pydantic import BaseModel, Field

from stream_inference.config import get_settings
from stream_inference.core import DriftMonitor, TransactionEvent
from stream_inference.modeling import load_artifacts, train_and_save
from stream_inference.processor import StreamingProcessor


class Request(BaseModel):
    event_id: str
    amount: float = Field(ge=0)
    hour: int = Field(ge=0, le=23)
    account_age_days: int = Field(ge=0)
    label: int | None = Field(default=None, ge=0, le=1)


@lru_cache
def get_processor() -> StreamingProcessor:
    settings = get_settings()
    if not settings.model_path.exists() or not settings.baseline_path.exists():
        train_and_save(settings.model_path, settings.baseline_path)
    model, baseline = load_artifacts(settings.model_path, settings.baseline_path)
    return StreamingProcessor(
        model,
        DriftMonitor(baseline["mean"], baseline["std"], settings.drift_threshold),
    )


ProcessorDependency = Annotated[StreamingProcessor, Depends(get_processor)]


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(title=settings.app_name, version=settings.app_version)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "healthy", "version": settings.app_version}

    @app.post("/predict")
    def predict(request: Request, processor: ProcessorDependency) -> dict[str, object]:
        return processor.process(TransactionEvent(**request.model_dump()))

    return app


app = create_app()
