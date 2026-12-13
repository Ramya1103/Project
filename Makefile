.PHONY: install test lint demo data run up down metrics clean

install:        ## editable install with dev + optional extras
	pip install -e ".[dev,spark,ge,aws]"
test:
	pytest
lint:
	ruff check src tests
demo:           ## simulate healthy days + a corrupted day, print findings
	sentinel demo --workdir demo_run --html
data:           ## fresh sample CSVs (clean)
	python scripts/make_sample_data.py
bad-data:       ## sample CSVs with injected defects
	python scripts/make_sample_data.py --defects duplicate_orders null_customers negative_amounts orphan_customers stale_data
run:
	sentinel run
up:
	docker compose up -d --build
down:
	docker compose down -v
metrics:
	sentinel serve-metrics --port 9108
clean:
	rm -rf demo_run reports sentinel_metadata.db .pytest_cache
