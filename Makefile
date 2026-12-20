.PHONY: produce test
produce:
	docker compose up -d --wait kafka
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic payments.events --partitions 3 --replication-factor 1
	uv run python -m payments.producer

test:
	uv run pytest -q
	uv run ruff check payments tests
