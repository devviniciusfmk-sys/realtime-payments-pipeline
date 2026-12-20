# Architecture

The producer keys Kafka messages by payment ID and orders simulated arrivals with a heap. Spark validates JSON against an explicit schema and keeps a rejection reason with each quarantined record. Valid records pass through a ten-minute event-time watermark and event-ID deduplication. Each Parquet sink has its own checkpoint.

The Airflow load task reads the Spark commit manifest, including compacted batches. It uploads one file to a named stage, checks the COPY row count against Parquet metadata and commits the audit row with the data. A repeat run skips audited filenames.

Cosmos renders the dbt graph as Airflow tasks. Staging removes repeated event IDs, intermediate models reconstruct payment lifecycles and an incremental merge updates payment facts. The daily mart enforces column types. A final task emits the metrics asset.
