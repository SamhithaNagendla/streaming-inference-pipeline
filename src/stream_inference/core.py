from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class TransactionEvent:
    event_id: str
    amount: float
    hour: int
    account_age_days: int
    label: int | None = None


class FeatureExtractor:
    @staticmethod
    def transform(event: TransactionEvent) -> list[float]:
        return [
            math.log1p(event.amount),
            event.hour / 23.0,
            min(event.account_age_days, 3650) / 3650.0,
        ]


class DriftMonitor:
    def __init__(self, baseline_mean, baseline_std, threshold: float = 2.5):
        self.mean = np.asarray(baseline_mean, float)
        self.std = np.maximum(np.asarray(baseline_std, float), 1e-6)
        self.threshold = threshold

    def score(self, features) -> float:
        return float(np.mean(np.abs((np.asarray(features) - self.mean) / self.std)))

    def is_drifted(self, features) -> bool:
        return self.score(features) >= self.threshold
