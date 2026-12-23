"""Split the Kafka stream into committed Parquet records and rejected inputs."""

import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def unreconciled_events(spark, root):
    """Count logical events absent from both committed outputs."""
    deliveries = spark.read.schema("partition INT, offset LONG, event_id STRING").parquet(
        str(root / "delivery_log")
    )
    rejected = spark.read.schema("partition INT, offset LONG").parquet(
        str(root / "quarantine")
    )
    accepted = spark.read.schema("event_id STRING").parquet(str(root / "payment_events"))
    missing = deliveries.join(rejected, ["partition", "offset"], "left_anti").join(
        accepted, "event_id", "left_anti"
    )
    # A delivery without an event ID can only be identified by its Kafka position.
    return missing.select(
        "event_id",
        F.when(F.col("event_id").isNull(), F.struct("partition", "offset")).alias("position"),
    ).distinct().count()


def main():
    connector = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
    spark = (
        SparkSession.builder.appName("payment-events")
        .config("spark.jars.packages", connector)
        .config(
            "spark.jars.ivySettings",
            str(Path(__file__).resolve().parents[1] / "scripts/ivy.xml"),
        )
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    root = Path(os.getenv("LANDING_DIR", "landing")).resolve()
    source = (
        spark.readStream.format("kafka")
        .option(
            "kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:19092")
        )
        .option("subscribe", "payments.events")
        .option("startingOffsets", "earliest")
        .load()
    )
    schema = (
        "event_id STRING, payment_id STRING, gateway STRING, amount_minor LONG, "
        "currency STRING, status STRING, occurred_at TIMESTAMP, _corrupt_record STRING"
    )
    parsed = (
        source.selectExpr(
            "partition",
            "offset",
            "timestamp AS delivered_at",
            "CAST(value AS STRING) AS raw",
        )
        .withColumn("record", F.from_json("raw", schema))
        .select("*", "record.*")
        .drop("record")
    )
    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), "invalid_json")
        .when(
            F.expr("event_id IS NULL OR payment_id IS NULL OR occurred_at IS NULL"),
            "missing_field",
        )
        .when(
            F.expr(
                "delivered_at IS NULL OR occurred_at > delivered_at + INTERVAL 1 MINUTE"
            ),
            "invalid_occurred_at",
        )
        .when(F.expr("occurred_at < delivered_at - INTERVAL 10 MINUTES"), "late_event")
        .when(
            F.expr("gateway IS NULL OR gateway NOT IN ('Stripe','PayPal','Adyen')"),
            "invalid_gateway",
        )
        .when(
            F.expr("currency IS NULL OR currency NOT IN ('BRL','EUR','USD')"),
            "invalid_currency",
        )
        .when(F.expr("amount_minor IS NULL OR amount_minor <= 0"), "invalid_amount")
        .when(
            F.expr(
                "status IS NULL OR status NOT IN ('authorized','captured','failed','refunded','chargeback')"
            ),
            "invalid_status",
        )
    )
    classified = parsed.withColumn("rejection_reason", reason)
    valid = (
        classified.where("rejection_reason IS NULL")
        .drop("delivered_at", "raw", "_corrupt_record", "rejection_reason")
        .withWatermark("occurred_at", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
        .withColumn("event_date", F.to_date("occurred_at"))
    )
    invalid = classified.where("rejection_reason IS NOT NULL").select(
        "partition", "offset", "raw", "rejection_reason"
    )
    trigger = os.getenv("STREAM_TRIGGER", "once")
    queries = []
    try:
        for name, frame in [
            ("payment_events", valid),
            ("quarantine", invalid),
            (
                "delivery_log",
                parsed.select("partition", "offset", "delivered_at", "raw", "event_id"),
            ),
        ]:
            writer = frame.writeStream.format("parquet").option(
                "checkpointLocation", str(root / "checkpoints" / name)
            )
            if name == "payment_events":
                writer = writer.partitionBy("event_date")
            writer = (
                writer.trigger(availableNow=True)
                if trigger == "once"
                else writer.trigger(processingTime=trigger)
            )
            queries.append(writer.start(str(root / name)))
        for query in queries:
            query.awaitTermination()
        if trigger == "once":
            missing = unreconciled_events(spark, root)
            print(f"Unreconciled events: {missing}", flush=True)
            return missing
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
