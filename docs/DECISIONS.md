# Decisions

- Use integer minor units until currency conversion. Seed FX rates make results reproducible.
- Bound streaming deduplication state with a watermark. Staging also deduplicates across batches.
- Use a single active DAG run to serialize loads into the local emulator. The audit table records committed filenames and row counts.
- Keep each staged file isolated. Local fakesnow supports the PUT and COPY path used here. It does not demonstrate cloud permissions, warehouse scaling, billing or operational equivalence.
- Treat the fakesnow HTTP process as disposable. Version 0.14.2 does not pass the CLI database directory into server mode. Recreating that container clears its SQL state. The Spark landing volume survives, so rerunning the DAG reconstructs the warehouse and its audit from committed Parquet files.

The local loader and DAG use the emulator. The optional dbt key-pair profile
(dbt/profiles.snowflake.yml.example) and snowflake/setup.sql are inactive
reference files. No account, user grant, key or warehouse has been tested.
A live loader would also need connection changes and a stage retention policy.

After each incremental merge, delete facts for held payments before rebuilding
the daily metrics. Missing gateways currently count as invalid gateways.
The demo fetches the Spark connector at runtime. Non-root images, dependency
and Actions digest pinning, and optional failure notifications are pending.
The README describes the demonstrated build. Exact original template parity
and remote CI remain unverified.

Metadata validation uses the standard library. Warehouse drivers and the DAG
structure check run in their respective Compose images.

Kafka CreateTime carries the synthetic delivery clock. Before watermarking,
reject events over one minute ahead or more than ten minutes behind that clock.
The delivery_log sink retains every input and its Kafka coordinates even when
cross-partition skew places a plausible event behind Spark's global watermark.
After a bounded run finishes writing all three sinks, the stream counts missing
events across their committed files. Kafka positions identify quarantined
deliveries, and event IDs identify accepted events and their repeat deliveries.

A synthetic payment has one gateway, currency and nominal amount across its
lifecycle. If events disagree, hold the entire payment until repaired. The
conflict view records distinct counts and its dbt test raises a warning.
