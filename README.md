# Realtime payments pipeline

## The problem

I built this local experiment to answer a payments question: how much did each gateway settle after refunds and chargebacks? A duplicate capture should count once. A broken message should remain traceable to its Kafka partition and offset.

## Stack

Python generates the events, Kafka carries them and Spark Structured Streaming writes Parquet. Airflow and Cosmos orchestrate the audited load and dbt models against the local fakesnow emulator.

## Architecture

```mermaid
flowchart LR
  Producer --> Kafka --> Spark
  Spark --> DeliveryLog[Delivery log]
  Spark --> Quarantine
  Spark --> Parquet
  Parquet --> Load[Audited PUT and COPY]
  Load --> RAW --> dbt --> Metrics
  Airflow --> Load
  Airflow --> dbt
```

## Run it

Install Docker with Compose, Make and uv. Allow the first build to fetch container images, Python dependencies and the Spark Kafka connector. Run these commands in the repository root.

```sh
make demo
```

I use synthetic events for three gateways and fixed exchange rates. The demo prints a daily table after Airflow runs the load and dbt tasks. The broker listens on loopback port 19092. The warehouse uses the local fakesnow emulator. I have not validated these commands against a Snowflake account.

The optional dbt key-pair profile is in [dbt/profiles.snowflake.yml.example](dbt/profiles.snowflake.yml.example).
Administrative DDL is in [snowflake/setup.sql](snowflake/setup.sql). The local
demo uses neither file. Both are untested against a live account.

### Reading the numbers

I divide captured payments by all accepted payment lifecycles for approval. Refund and chargeback rates use captured payments as their denominator. I attribute net BRL to the first observed event date. Reversals without enough captured value are held out of the fact table.

After a bounded run, Spark prints the number of unreconciled events. It matches
quarantined deliveries by Kafka partition and offset, then removes accepted
event IDs and counts each remaining ID once. A delivery without an ID is
identified by its Kafka position. The log retains the raw data for inspection.

dbt warns on unmatched reversals. Inspect `int_unmatched_reversals` for the
held payments before using the daily totals.

See [architecture](docs/ARCHITECTURE.md) and [decisions](docs/DECISIONS.md).

### Recorded output

![Daily results from the local emulator run](docs/screenshots/main.png)

I generated 2,112 Kafka records with the default seed. Spark wrote 2,049 distinct valid events and retained 19 rejected records for inspection. I loaded the three committed files again and verified that the audit remained at 2,049 rows.

## Tests

```sh
make test
make checkpoint
```

Pytest checks synthetic delivery and Spark commit metadata. Ruff and the
document checks run with `make test`. CI runs `make checkpoint` in the Spark
image. It restarts the stream with its saved offsets and checks valid,
quarantined and unreconciled events, including repeat deliveries. The demo runs dbt models and data tests through
Airflow. CI also runs the complete build, including dbt unit tests:

```sh
docker compose exec -T -e FAKESNOW_HOST=warehouse warehouse dbt build --project-dir dbt --profiles-dir dbt
```

## How I built it

I built this demo with help from AI agents. They wrote pipeline code and tests,
then exercised the changes against synthetic gateway events and a local
warehouse emulator. A checkpoint replay exposed how one late event could be
missing from both the accepted and rejected outputs. The stream now reports
that gap. A separate replay of the warehouse load checks that reading the same
committed files twice leaves the payment totals unchanged.

## Roadmap

Define a replay procedure for events that arrive behind the watermark and
validate the key-pair profile on a Snowflake trial account.

Contact: vinicius@ambern.dev
