# Start Here

1. `pip install -e ".[dev]"`
2. `pytest`
3. `cp .env.example .env`
4. `bash scripts/verify_streaming.sh`
5. Inspect the Delta paths and explain how Spark checkpoints prevent replay from starting at offset 0.
