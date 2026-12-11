.PHONY: up down logs ps test-unit test-integration seed backfill export demo fault-test lint

up:
	docker compose up -d --build

down:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f movie-service aggregation-service clickhouse

test-unit:
	python3 -m unittest discover -s tests -p "test_unit.py" -v

test-integration:
	python3 tests/test_pipeline.py

seed:
	curl -sf -X POST http://localhost:8085/generator/seed \
		-H "Content-Type: application/json" \
		-d '{"days": 14, "users_per_day": 30, "seed": 42}' | python3 -m json.tool

backfill:
	curl -sf -X POST "http://localhost:8086/aggregate/backfill?days=14" | python3 -m json.tool

export:
	curl -sf -X POST "http://localhost:8086/export?date=$$(date -u +%Y-%m-%d)" | python3 -m json.tool

demo:
	bash scripts/e2e_demo.sh

fault-test:
	@echo "Stopping kafka-2 to verify 2-broker fault tolerance (RF=2, min.insync.replicas=1)..."
	docker compose stop kafka-2
	@sleep 3
	python3 tests/test_pipeline.py
	@echo "Restarting kafka-2..."
	docker compose start kafka-2

lint:
	python3 -m py_compile services/movie-service/app/*.py services/aggregation-service/app/*.py tests/*.py
	python3 -c "import json; json.load(open('schemas/movie_event.avsc')); json.load(open('grafana/dashboards/cinema_analytics.json')); print('JSON OK')"
	python3 -c "import yaml; yaml.safe_load(open('docker-compose.yml')); yaml.safe_load(open('grafana/provisioning/datasources/clickhouse.yml')); yaml.safe_load(open('grafana/provisioning/dashboards/dashboards.yml')); print('YAML OK')"
