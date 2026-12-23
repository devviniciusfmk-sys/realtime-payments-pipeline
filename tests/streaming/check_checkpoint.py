"""Run in the stream image with the repo on PYTHONPATH and Java available."""

import json
import os
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.streaming import DataStreamReader

from payments import stream

root = Path(tempfile.mkdtemp())
source = root / "input"
source.mkdir()
os.environ["LANDING_DIR"] = str(root / "output")
original = DataStreamReader.load
config = SparkSession.Builder.config


def local_config(self, key=None, *args, **kwargs):
    if isinstance(key, str) and key.startswith("spark.jars"):
        return self
    return config(self, key, *args, **kwargs)


def read_local(self, *args, **kwargs):
    spark = SparkSession.getActiveSession()
    reader = spark.readStream.format("json").schema(
        "partition INT, offset LONG, timestamp TIMESTAMP, value STRING"
    )
    return original(reader.option("maxFilesPerTrigger", 1), str(source))


SparkSession.Builder.config = local_config
DataStreamReader.load = read_local


def batch(offset, hour, occurred, event_id=None):
    delivered = f"2026-01-01T{hour}:00:00Z"
    event = {
        "event_id": str(offset if event_id is None else event_id),
        "payment_id": str(offset),
        "gateway": "Stripe",
        "currency": "BRL",
        "status": "captured",
        "amount_minor": 500,
        "occurred_at": occurred,
    }
    row = {
        "partition": 0,
        "offset": offset,
        "timestamp": delivered,
        "value": json.dumps(event),
    }
    (source / str(offset)).write_text(json.dumps(row) + "\n")


batch(0, "10", "2099-01-01T00:00:00Z")
batch(1, "11", "2026-01-01T11:00:00Z")
assert stream.main() == 0
batch(2, "12", "2026-01-01T12:00:00Z")
batch(3, "12", "2025-12-31T23:00:00Z")
batch(4, "10", "2026-01-01T10:00:00Z")
batch(5, "10", "2026-01-01T10:00:00Z", event_id=4)
batch(6, "11", "2026-01-01T11:00:00Z", event_id=1)
assert stream.main() == 1
spark = SparkSession.builder.getOrCreate()


def rows(name):
    return spark.read.parquet(str(root / "output" / name)).collect()


valid = sorted(row.offset for row in rows("payment_events"))
print("Committed offsets", valid, flush=True)
assert valid == [1, 2]
rejected = {r.offset: r.rejection_reason for r in rows("quarantine")}
assert rejected == {0: "invalid_occurred_at", 3: "late_event"}, rejected
assert sorted(row.offset for row in rows("delivery_log")) == list(range(7))
print("Checkpoint replay: 7 traceable deliveries, 1 unreconciled event; rejected:", rejected)
spark.stop()
