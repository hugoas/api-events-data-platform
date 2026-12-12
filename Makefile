.PHONY: env build up status test check-deps down

env:
	python scripts/create_local_env.py

build:
	docker compose build

up:
	docker compose up -d --wait

status:
	docker compose ps -a

test:
	docker compose exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m pytest -q -p no:cacheprovider

check-deps:
	docker compose exec -T airflow-scheduler python -m pip check
	docker compose exec -T airflow-scheduler /opt/pipeline-venv/bin/python -m pip check

down:
	docker compose down
