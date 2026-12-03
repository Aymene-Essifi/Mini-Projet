"""Ingestion continue Kafka vers Delta Bronze."""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

from maintpredict.spark_common import create_spark, lakehouse_path


EVENT_FIELDS = [
    T.StructField("id", T.StringType()),
    T.StructField("run_id", T.StringType()),
    T.StructField("machine_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("temperature_c", T.DoubleType()),
    T.StructField("vibration_mm_s", T.DoubleType()),
    T.StructField("pressure_bar", T.DoubleType()),
    T.StructField("load_pct", T.DoubleType()),
    T.StructField("operating_hours", T.DoubleType()),
    T.StructField("failure_next_24h", T.BooleanType()),
]
CDC_SCHEMA = T.StructType(
    [
        T.StructField("before", T.StructType(EVENT_FIELDS)),
        T.StructField("after", T.StructType(EVENT_FIELDS)),
        T.StructField("op", T.StringType()),
        T.StructField("ts_ms", T.LongType()),
    ]
)


def _write_metrics(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=str(path.parent), delete=False
    ) as temporary:
        json.dump(payload, temporary, indent=2)
        temporary_path = Path(temporary.name)
    os.replace(temporary_path, path)


def update_metrics(batch_df, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    enriched = batch_df.withColumn("ingested_at", F.current_timestamp())
    enriched.write.format("delta").mode("append").save(
        lakehouse_path("bronze", "sensor_events")
    )
    metrics_path = (
        Path(os.environ.get("DATA_ROOT", "/data"))
        / "monitoring"
        / "stream_metrics.json"
    )
    metrics = (
        json.loads(metrics_path.read_text(encoding="utf-8"))
        if metrics_path.exists()
        else {}
    )
    by_run = metrics.setdefault("events_by_run", {})
    counts = (
        enriched.filter(F.col("event_id").isNotNull())
        .groupBy("run_id")
        .count()
        .collect()
    )
    for row in counts:
        by_run[row["run_id"]] = int(by_run.get(row["run_id"], 0)) + int(row["count"])

    count = enriched.count()
    invalid = enriched.filter(
        F.col("event_id").isNull()
        | F.col("machine_id").isNull()
        | F.col("event_time").isNull()
    ).count()
    latest = enriched.agg(F.max(F.unix_timestamp("event_time")).alias("latest")).first()
    metrics["processed_total"] = int(metrics.get("processed_total", 0)) + count
    metrics["invalid_total"] = int(metrics.get("invalid_total", 0)) + invalid
    metrics["last_event_epoch"] = int(latest["latest"] or 0)
    metrics["last_batch_epoch"] = time.time()
    metrics["last_batch_id"] = int(batch_id)
    _write_metrics(metrics_path, metrics)
    print("Spark microbatch %d: %d événement(s), %d invalide(s)." % (batch_id, count, invalid))


def main() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "maintpredict.public.sensor_events")
    checkpoint = (
        Path(os.environ.get("DATA_ROOT", "/data")) / "checkpoints" / "streaming"
    )
    spark = create_spark("MaintiPredict-Kafka-to-Delta", kafka=True)
    records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    cdc = F.from_json(F.col("value").cast("string"), CDC_SCHEMA)
    parsed = records.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        cdc.alias("cdc"),
    )
    after = F.col("cdc.after")
    output = parsed.select(
        "raw_value",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        F.col("cdc.op").alias("operation"),
        after.id.alias("event_id"),
        after.run_id.alias("run_id"),
        after.machine_id.alias("machine_id"),
        after.event_time.cast("timestamp").alias("event_time"),
        after.temperature_c.alias("temperature_c"),
        after.vibration_mm_s.alias("vibration_mm_s"),
        after.pressure_bar.alias("pressure_bar"),
        after.load_pct.alias("load_pct"),
        after.operating_hours.alias("operating_hours"),
        after.failure_next_24h.alias("failure_next_24h"),
    )
    query = (
        output.writeStream.foreachBatch(update_metrics)
        .option("checkpointLocation", str(checkpoint))
        .trigger(processingTime="5 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()