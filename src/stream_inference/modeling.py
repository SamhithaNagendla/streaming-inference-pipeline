from __future__ import annotations

import json
from pathlib import Path

import joblib
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler


def train_and_save(model_path: str | Path, baseline_path: str | Path, seed: int = 7):
    rng = np.random.default_rng(seed)
    features = rng.normal(size=(4000, 3))
    logits = 1.5 * features[:, 0] + 0.8 * features[:, 1] - 0.4 * features[:, 2]
    labels = (logits + rng.normal(scale=0.8, size=len(features)) > 0).astype(int)
    split = 3200
    model = Pipeline(
        [("scale", StandardScaler()), ("classifier", LogisticRegression(max_iter=500))]
    ).fit(features[:split], labels[:split])
    accuracy = accuracy_score(labels[split:], model.predict(features[split:]))

    model_target = Path(model_path)
    baseline_target = Path(baseline_path)
    model_target.parent.mkdir(parents=True, exist_ok=True)
    baseline_target.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, model_target)
    baseline = {
        "mean": features[:split].mean(axis=0).tolist(),
        "std": features[:split].std(axis=0).tolist(),
        "training_samples": split,
        "validation_samples": len(features) - split,
        "validation_accuracy": round(float(accuracy), 4),
        "seed": seed,
    }
    baseline_target.write_text(json.dumps(baseline, indent=2), encoding="utf-8")
    return model, baseline


def load_artifacts(model_path: str | Path, baseline_path: str | Path):
    model = joblib.load(model_path)
    baseline = json.loads(Path(baseline_path).read_text(encoding="utf-8"))
    return model, baseline
