.PHONY: up down logs ps test validate demo cl-check nodetool

up:
	docker compose up -d --build

down:
	docker compose down -v

logs:
	docker compose logs -f wms-producer warehouse-consumer

ps:
	docker compose ps

test:
	python3 -m unittest discover -s tests -v

validate:
	python3 -m py_compile services/warehouse-consumer/app/*.py services/wms-producer/app/*.py scripts/check_cl.py tests/test_unit.py

demo:
	bash scripts/e2e_demo.sh

cl-check:
	docker compose exec warehouse-consumer python /app/scripts/check_cl.py

nodetool:
	docker compose exec cassandra-1 nodetool status
