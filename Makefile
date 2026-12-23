.PHONY: produce test
produce:
	docker compose up -d --wait kafka
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic payments.events --partitions 3 --replication-factor 1
	uv run python -m payments.producer

test:
	uv run pytest -q
	uv run ruff check payments tests dags scripts
	sh scripts/check_docs.sh

.PHONY: checkpoint
checkpoint:
	docker compose run --build --rm --no-deps -e PYTHONPATH=/app stream python tests/streaming/check_checkpoint.py

.PHONY: demo
demo:
	docker compose up -d --build --wait warehouse kafka
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic payments.events --partitions 3 --replication-factor 1
	docker compose exec -T warehouse python -m payments.producer --bootstrap kafka:9092
	docker compose run --build --rm stream
	docker compose run --build --rm --no-deps airflow bash -ec 'airflow db migrate && python scripts/check_dag.py && airflow dags test payments_pipeline'
	docker compose exec -T -e FAKESNOW_HOST=warehouse warehouse python -m payments.report
