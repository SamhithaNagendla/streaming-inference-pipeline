from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "Streaming Inference Pipeline"
    app_version: str = "0.2.0"
    model_path: Path = Path("artifacts/model.joblib")
    baseline_path: Path = Path("artifacts/baseline.json")
    kafka_bootstrap: str = "localhost:9092"
    input_topic: str = "transactions"
    output_topic: str = "transaction-predictions"
    checkpoint_path: str = "data/checkpoints"
    predictions_path: str = "data/predictions"
    drift_metrics_path: str = "data/drift_metrics"
    drift_threshold: float = 2.5

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="STREAM_",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    def prepare(self) -> None:
        self.model_path.parent.mkdir(parents=True, exist_ok=True)
        self.baseline_path.parent.mkdir(parents=True, exist_ok=True)
        Path(self.checkpoint_path).mkdir(parents=True, exist_ok=True)
        Path(self.predictions_path).mkdir(parents=True, exist_ok=True)
        Path(self.drift_metrics_path).mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings() -> Settings:
    settings = Settings()
    settings.prepare()
    return settings
