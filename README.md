# Streaming Inference Pipeline

A real event-driven ML inference project: transaction events are published to Redpanda, consumed by
Spark Structured Streaming, scored with a persisted scikit-learn model, and written to Delta Lake
prediction and drift-metric tables.

## Implemented data flow

`Producer -> Redpanda -> Spark foreachBatch -> trained model -> Delta predictions + Delta drift metrics`

The direct FastAPI predictor uses the same model and processor for debugging and low-volume checks;
it is not presented as the streaming path.

## Operational signals

- model version on every prediction;
- per-record drift score and alert;
- per-micro-batch average/max drift and alert rate;
- rolling accuracy when delayed labels are present;
- durable Spark checkpointing;
- model and baseline artifacts generated from deterministic training data.

## Local tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

## End-to-end Docker verification

```bash
cp .env.example .env
bash scripts/verify_streaming.sh
```

This starts Redpanda, trains the model, launches Spark Structured Streaming, publishes normal and
drifted transactions, and confirms that both Delta output locations contain data.

## Current limitations

- the local Spark job collects each micro-batch before scoring, which is suitable for a demonstrable
  MVP but should be replaced with vectorized executor-side inference at high scale;
- Delta dependencies may require Maven access during the first Spark image run;
- alert delivery is represented by the Delta drift table rather than PagerDuty or SNS.

## Local Test Result

This project was tested locally on macOS using Python 3.11 and Docker Desktop.

```bash
pytest
ruff check .
bash scripts/verify_streaming.sh

7 passed
Test coverage: 93.99%
Ruff: All checks passed
Streaming verification: Passed

```
