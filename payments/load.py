"""Load only files present in Spark's sink commit log."""

import hashlib
import os
from pathlib import Path

import pyarrow.parquet as pq
import snowflake.connector

from payments.metadata import committed_files, upload_path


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
            file = upload_path(root, relative)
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
