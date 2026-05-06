.PHONY: help install up down logs producer consumer dashboard test lint format clean

help:
	@echo "Available targets:"
	@echo "  install      Create venv + install dev deps"
	@echo "  up           Start the full stack (kafka + postgres + producer + consumer + streamlit)"
	@echo "  down         Stop and remove all containers + volumes"
	@echo "  logs         Tail logs from the consumer"
	@echo "  producer     Run the producer locally (talks to localhost:9092)"
	@echo "  consumer     Run the consumer locally (spark-submit)"
	@echo "  dashboard    Launch the Streamlit dashboard"
	@echo "  test         pytest with coverage"
	@echo "  lint         ruff + black checks"
	@echo "  format       Auto-fix lint and format"
	@echo "  clean        Remove venv and caches"

install:
	uv venv --python 3.11
	uv pip install -e ".[dev]"

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f consumer

producer:
	uv run streaming producer

consumer:
	uv run streaming consumer

dashboard:
	uv run streamlit run src/streaming/dashboard/app.py

test:
	uv run pytest --cov=src/streaming --cov-report=term-missing --cov-fail-under=60

lint:
	uv run ruff check . && uv run black --check .

format:
	uv run ruff check --fix . && uv run black .

clean:
	rm -rf .venv __pycache__ .pytest_cache .ruff_cache .coverage htmlcov dist build
	rm -rf spark-warehouse metastore_db derby.log
	find . -type d -name __pycache__ -exec rm -rf {} +
