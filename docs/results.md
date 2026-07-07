# Validation Results

## Automated validation in the development environment

- Tests passed: **7**
- Branch-aware coverage: **93.99%**
- Ruff lint checks: **passed**
- Python compilation: **passed**
- Docker Compose YAML parsing: **passed**

## Upgrade completed

Redpanda producer, Spark Structured Streaming, trained model, Delta predictions and drift metrics.

## External integration status

Core and micro-batch logic validated locally; run verify_streaming.sh for Spark/Redpanda/Delta evidence.

Do not add throughput, latency, recovery time, cloud cost, or live model-quality numbers to a resume
until the corresponding integration or benchmark script has been run on the machine used for the
claim and the raw result has been committed under `docs/` or `benchmark-results/`.
