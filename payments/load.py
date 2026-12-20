"""Load only files present in Spark's sink commit log."""

import hashlib
import json
import os
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow.parquet as pq
import snowflake.connector


def committed_files(root):
    root = root.resolve()
    metadata = root / "_spark_metadata"
    paths = set()
    batches = sorted(
        (p for p in metadata.iterdir() if p.name.split(".")[0].isdigit()),
        key=lambda p: int(p.name.split(".")[0]),
    )
    for batch in batches:
        if batch.suffix == ".compact":
            paths.clear()
        for line in batch.read_text().splitlines()[1:]:
            item = json.loads(line)
            source = Path(unquote(urlparse(item["path"]).path))
            # Workers may mount the same landing volume at different absolute paths.
            relative = Path(source.parent.name, source.name)
            if not relative.parts[0].startswith("event_date="):
                raise ValueError("Unexpected Spark output partition")
            if item["action"] == "add":
                paths.add(relative)
            else:
                paths.discard(relative)
    return sorted(paths)


def connect():
    return snowflake.connector.connect(
        account="fakesnow",
        host=os.getenv("FAKESNOW_HOST", "127.0.0.1"),
        port=64616,
        protocol="http",
        user="emulator",
        password="emulator",
        network_timeout=120,
    )


def load():
    root = Path(os.getenv("LANDING_DIR", "landing")) / "payment_events"
    with connect() as conn, conn.cursor() as cur:
        for ddl in [
            "create database if not exists PAYMENTS",
            "use database PAYMENTS",
            "create schema if not exists ANALYTICS",
            "create schema if not exists RAW",
            "use schema RAW",
            'create table if not exists payment_events (event_id varchar, payment_id varchar, gateway varchar, currency varchar, status varchar, amount_minor number, occurred_at timestamp_ntz, "PARTITION" number, "OFFSET" number, ingested_at timestamp_ntz default current_timestamp())',
            "create table if not exists load_audit (file_name varchar primary key, row_count number, loaded_at timestamp_ntz default current_timestamp())",
        ]:
            cur.execute(ddl)
        for relative in committed_files(root):
            key = str(relative)
            cur.execute("select count(*) from load_audit where file_name=%s", (key,))
            if cur.fetchone()[0]:
                continue
            file = (root / relative).resolve()
            expected = pq.ParquetFile(file).metadata.num_rows
            stage = "FILES_" + hashlib.sha256(key.encode()).hexdigest()[:24]
            cur.execute(f"create stage if not exists {stage}")
            cur.execute(
                f"put 'file://{file}' @{stage} auto_compress=false overwrite=true"
            )
            try:
                cur.execute("begin")
                cur.execute(
                    f"copy into payment_events from @{stage} file_format=(type=parquet use_logical_type=true) match_by_column_name=case_insensitive purge=true force=true"
                )
                result = cur.fetchall()
                cur.execute(
                    "update payment_events set ingested_at=current_timestamp() where ingested_at is null"
                )
                if sum(row[3] for row in result) != expected:
                    raise ValueError(f"Unexpected COPY count for {key}")
                cur.execute(
                    "insert into load_audit (file_name,row_count) values (%s,%s)",
                    (key, expected),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        cur.execute("select count(*), sum(row_count) from load_audit")
        print("Audited files and rows:", cur.fetchone())


if __name__ == "__main__":
    load()
