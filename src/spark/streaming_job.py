"""Spark Structured Streaming entrypoint for Greenhouse real-time processing (Python 3.8+)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from typing import Any, List

from pyspark.sql import SparkSession, functions as F

from src.spark.db import (
    CropThresholdRepository,
    PostgresCooldownStore,
    PostgresServingSink,
)
from src.spark.dosing_rules import (
    commit_recommendation_cooldowns,
    evaluate_dosing_recommendations,
)
from src.spark.kafka_sink import (
    build_kafka_producer,
    publish_alerts,
    publish_recommendations,
)
from src.spark.processor import (
    CleanedReading,
    RollingWindowStore,
    compute_out_of_range_minutes,
    compute_window_aggregates,
    evaluate_alerts,
    filter_future_skew_readings,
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
    kafka_alerts_topic = os.getenv("KAFKA_TOPIC_ALERTS", "greenhouse.alerts")
    kafka_recommendations_topic = os.getenv(
        "KAFKA_TOPIC_RECOMMENDATIONS",
        "greenhouse.recommendations",
    )
    cooldown_minutes = int(os.getenv("COOLDOWN_MINUTES", "15"))
    dosing_min_samples = int(os.getenv("DOSING_MIN_SAMPLES", "3"))
    checkpoint_dir = os.getenv("SPARK_CHECKPOINT_DIR", "/app/checkpoints/telemetry")
    trigger_seconds = os.getenv("SPARK_TRIGGER_SECONDS", "10")

    spark = build_spark_session()
    threshold_repo = CropThresholdRepository(ttl_seconds=30.0)
    serving_sink = PostgresServingSink()
    cooldown_store = PostgresCooldownStore(serving_sink)
    rec_producer = build_kafka_producer(kafka_bootstrap)
    window_store = RollingWindowStore(retention_minutes=35)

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

        now_utc = datetime.now(timezone.utc)
        cleaned_batch = filter_future_skew_readings(
            cleaned_batch,
            now_utc=now_utc,
            max_future_skew_minutes=window_store.max_future_skew_minutes,
        )
        if not cleaned_batch:
            return

        retained = window_store.add_and_prune(cleaned_batch, now_utc=now_utc)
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
        cooldown_store.prefetch_all()
        try:
            recommendations = evaluate_dosing_recommendations(
                retained,
                thresholds,
                cooldown_store,
                now_utc=batch_now_utc,
                window_minutes=10,
                cooldown_minutes=cooldown_minutes,
                pump_devices_by_zone=pump_devices,
                commit_cooldown=False,
                min_samples=dosing_min_samples,
            )

            serving_sink.upsert_zone_aggregates(aggregates)
            serving_sink.upsert_alerts(alerts)
            publish_alerts(
                rec_producer,
                kafka_alerts_topic,
                alerts,
                severity_filter="high",
            )
            serving_sink.upsert_out_of_range_minutes(oor_rows)
            serving_sink.upsert_recommendations(recommendations)
            publish_recommendations(
                rec_producer,
                kafka_recommendations_topic,
                recommendations,
            )
            # Persist Cooldown only after PostgreSQL upsert and Kafka delivery succeed so retries stay idempotent.
            commit_recommendation_cooldowns(recommendations, cooldown_store)
        finally:
            cooldown_store.clear_cache()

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
