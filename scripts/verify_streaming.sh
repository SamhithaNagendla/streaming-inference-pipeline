#!/usr/bin/env bash
set -euo pipefail
cp -n .env.example .env || true
rm -rf data/predictions data/drift_metrics data/checkpoints
mkdir -p data/predictions data/drift_metrics data/checkpoints
docker compose up -d --build
for _ in $(seq 1 60); do
  if curl -fsS http://localhost:8000/health >/dev/null; then break; fi
  sleep 2
done
docker compose run --rm api python scripts/produce_demo.py
for _ in $(seq 1 60); do
  if find data/predictions -type f | grep -q . && find data/drift_metrics -type f | grep -q .; then
    echo "predictions and drift Delta tables created"
    exit 0
  fi
  sleep 3
done
echo "streaming integration did not create Delta output" >&2
exit 1
