# Decisions

- Use integer minor units until currency conversion. Seed FX rates make results reproducible.
- Bound streaming deduplication state with a watermark. Staging also deduplicates across batches.
- Use a single active DAG run to serialize loads into the local emulator. The audit table records committed filenames and row counts.
- Keep each staged file isolated. Local fakesnow supports the PUT and COPY path used here. It does not demonstrate cloud permissions, warehouse scaling, billing or operational equivalence.
- Treat the fakesnow HTTP process as disposable. Version 0.14.2 does not pass the CLI database directory into server mode. Recreating that container clears its SQL state. The Spark landing volume survives, so rerunning the DAG reconstructs the warehouse and its audit from committed Parquet files.
