# Realtime payments pipeline

## The problem

I built this local experiment to answer a payments question: how much did each gateway settle after refunds and chargebacks? A duplicate capture should count once. A broken message should remain traceable to its Kafka partition and offset.

## Stack

Python generates the events, Kafka carries them and Spark Structured Streaming writes Parquet. Airflow and Cosmos orchestrate the audited load and dbt models against the local fakesnow emulator.

## Architecture

```mermaid
flowchart LR
  Producer --> Kafka --> Spark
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

See [architecture](docs/ARCHITECTURE.md) and [decisions](docs/DECISIONS.md).

### Recorded output

![Daily results from the local emulator run](docs/screenshots/main.png)

I generated 2,112 Kafka records with the default seed. Spark wrote 2,049 distinct valid events and retained 19 rejected records for inspection. I loaded the three committed files again and verified that the audit remained at 2,049 rows.

## Tests

```sh
make test
```

Pytest checks synthetic delivery and Spark commit metadata. Ruff and the
document checks also run here. The demo runs dbt models and data tests through
Airflow. CI also runs the complete build, including dbt unit tests:

```sh
docker compose exec -T -e FAKESNOW_HOST=warehouse warehouse dbt build --project-dir dbt --profiles-dir dbt
```

## How I built it

I started with a repeatable stream of synthetic gateway events so I could trace one payment from Kafka to its daily total. I checked the warehouse load by replaying committed files and tested the rate calculations against four payments with known outcomes.

## Roadmap

Local independent review found event-time and lifecycle issues. Next steps are
to review the corrections and define replay procedures for late deliveries.
Hosted CI and an optional Snowflake trial remain unverified.

Contact: vinicius@ambern.dev
