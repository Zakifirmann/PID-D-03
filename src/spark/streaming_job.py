"""Spark Structured Streaming entrypoint for Greenhouse real-time processing (Python 3.8+)."""

from __future__ import annotations

import json
import os
from typing import Any, List

from pyspark.sql import SparkSession, functions as F

from src.spark.db import (
    CropThresholdRepository,
    PostgresCooldownStore,
    PostgresServingSink,
)
from src.spark.dosing_rules import DosingRecommendation, evaluate_dosing_recommendations
from src.spark.processor import (
    CleanedReading,
    RollingWindowStore,
    compute_out_of_range_minutes,
    compute_window_aggregates,
    evaluate_alerts,
    sanitize_reading_inflight,
)


def build_spark_session() -> SparkSession:
    """Create local-mode SparkSession within ADR-0001 memory limits."""
    spark = (
        SparkSession.builder.appName("Greenhouse-Structured-Streaming")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _recommendation_partition(zone_id: str, num_partitions: int = 3) -> int:
    """Distribute BED-01..BED-04 deterministically across Kafka recommendation partitions."""
    if zone_id.startswith("BED-"):
        suffix = zone_id[len("BED-"):]
        if suffix.isdigit():
            return (int(suffix) - 1) % num_partitions
    return sum(zone_id.encode("utf-8")) % num_partitions


def _build_kafka_producer(bootstrap_servers: str) -> Any:
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        acks="all",
        retries=3,
    )


def _publish_recommendations(
    producer: Any,
    topic: str,
    recommendations: List[DosingRecommendation],
) -> None:
    if not recommendations:
        return
    for rec in recommendations:
        encoded = json.dumps(rec.to_dict()).encode("utf-8")
        producer.send(
            topic,
            key=rec.zone_id.encode("utf-8"),
            value=encoded,
            partition=_recommendation_partition(rec.zone_id),
        )
    producer.flush(timeout=5)


def _parse_batch_readings(batch_df: Any) -> List[CleanedReading]:
    cleaned: List[CleanedReading] = []
    for row in batch_df.select(F.col("value").cast("string").alias("raw_json")).toLocalIterator():
        raw_str = row.raw_json
        if not raw_str:
            continue
        try:
            parsed = json.loads(raw_str)
        except json.JSONDecodeError:
            continue
        sanitized = sanitize_reading_inflight(parsed)
        if sanitized is not None:
            cleaned.append(sanitized)
    return cleaned


def main() -> None:
    """Run Kafka -> Spark Structured Streaming -> PostgreSQL + Kafka recommendation pipeline."""
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    kafka_topic = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")
    kafka_recommendations_topic = os.getenv(
        "KAFKA_TOPIC_RECOMMENDATIONS",
        "greenhouse.recommendations",
    )
    cooldown_minutes = int(os.getenv("COOLDOWN_MINUTES", "15"))
    checkpoint_dir = os.getenv("SPARK_CHECKPOINT_DIR", "/app/checkpoints/telemetry")
    trigger_seconds = os.getenv("SPARK_TRIGGER_SECONDS", "10")

    spark = build_spark_session()
    threshold_repo = CropThresholdRepository(ttl_seconds=30.0)
    serving_sink = PostgresServingSink()
    cooldown_store = PostgresCooldownStore(serving_sink)
    rec_producer = _build_kafka_producer(kafka_bootstrap)
    window_store = RollingWindowStore(retention_minutes=60)

    # Warm MySQL threshold and pump Device lookups before starting the streaming loop.
    threshold_repo.get_thresholds()
    threshold_repo.get_pump_devices()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "5000")
        .option("failOnDataLoss", "false")
        .load()
    )

    def process_microbatch(batch_df: Any, epoch_id: int) -> None:
        cleaned_batch = _parse_batch_readings(batch_df)
        if not cleaned_batch:
            return

        retained = window_store.add_and_prune(cleaned_batch)
        thresholds = threshold_repo.get_thresholds()
        pump_devices = threshold_repo.get_pump_devices()

        active_agg_keys = {
            (
                r.zone_id,
                win_min,
                r.event_time_utc.replace(
                    minute=(r.event_time_utc.minute // win_min) * win_min,
                    second=0,
                    microsecond=0,
                ),
            )
            for r in cleaned_batch
            if r.device_type != "pump"
            for win_min in (5, 30)
        }
        active_oor_buckets = {
            (r.zone_id, r.event_time_utc.replace(second=0, microsecond=0))
            for r in cleaned_batch
            if r.device_type == "nutrient"
        }

        aggregates = compute_window_aggregates(
            retained,
            window_sizes_min=(5, 30),
            active_keys=active_agg_keys,
        )
        alerts = evaluate_alerts(cleaned_batch, thresholds)
        oor_rows = compute_out_of_range_minutes(
            retained,
            thresholds,
            active_buckets=active_oor_buckets,
        )

        batch_now_utc = max(r.event_time_utc for r in cleaned_batch)
        recommendations = evaluate_dosing_recommendations(
            retained,
            thresholds,
            cooldown_store,
            now_utc=batch_now_utc,
            window_minutes=10,
            cooldown_minutes=cooldown_minutes,
            pump_devices_by_zone=pump_devices,
        )

        serving_sink.upsert_zone_aggregates(aggregates)
        serving_sink.upsert_alerts(alerts)
        serving_sink.upsert_out_of_range_minutes(oor_rows)
        serving_sink.upsert_recommendations(recommendations)
        _publish_recommendations(
            rec_producer,
            kafka_recommendations_topic,
            recommendations,
        )

        print(
            f"Spark batch epoch={epoch_id}: cleaned={len(cleaned_batch)} "
            f"retained={len(retained)} aggregates={len(aggregates)} "
            f"alerts={len(alerts)} oor_minutes={len(oor_rows)} "
            f"recommendations={len(recommendations)}",
            flush=True,
        )

    query = (
        raw_stream.writeStream.outputMode("update")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_microbatch)
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )

    print(
        f"Spark streaming started: kafka={kafka_bootstrap} topic={kafka_topic} "
        f"recommendations_topic={kafka_recommendations_topic} "
        f"cooldown_minutes={cooldown_minutes} trigger={trigger_seconds}s",
        flush=True,
    )

    try:
        query.awaitTermination()
    finally:
        query.stop()
        rec_producer.close()
        serving_sink.close()
        spark.stop()


if __name__ == "__main__":
    main()
