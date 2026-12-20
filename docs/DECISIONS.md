# Decisions

- Use integer minor units until currency conversion. Seed FX rates make results reproducible.
- Bound streaming deduplication state with a watermark. Staging also deduplicates across batches.
- Use a single active DAG run to serialize loads into the local emulator. The audit table records committed filenames and row counts.
- Keep each staged file isolated. Local fakesnow supports the PUT and COPY path used here. It does not demonstrate cloud permissions, warehouse scaling, billing or operational equivalence.
