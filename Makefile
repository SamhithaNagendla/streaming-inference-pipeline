.PHONY: install test lint run docker-up docker-down
install:
	pip install -e ".[dev]"
test:
	pytest --cov=stream_inference --cov-report=term-missing
lint:
	ruff check .
run:
	uvicorn stream_inference.api:app --reload
docker-up:
	docker compose up --build
docker-down:
	docker compose down -v
