"""One-shot Docker Compose entrypoint for 7-day historical backfill in MongoDB."""

from __future__ import annotations

import os
import time

from src.simulator.backfill import execute_backfill, load_catalog_from_mysql
from src.simulator.mongo_sink import connect_mongo_from_env, ensure_manifest_indexes


def main() -> None:
    """Execute idempotent 7-day historical backfill from MySQL master catalog into MongoDB."""
    started = time.monotonic()
    days = int(os.getenv("SIM_BACKFILL_DAYS", "7"))
    dirty_rate = float(os.getenv("SIM_DIRTY_RATE", "0.05"))
    seed = int(os.getenv("SIM_BACKFILL_SEED", "20260601"))
    readings_coll_name = os.getenv("MONGO_COLLECTION_READINGS", "sensor_readings")
    manifest_coll_name = os.getenv("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest")

    zones, devices = load_catalog_from_mysql()
    mongo_client, db = connect_mongo_from_env()
    try:
        readings_coll = db[readings_coll_name]
        manifest_coll = db[manifest_coll_name]
        readings_coll.create_index([("zone_id", 1), ("ingested_at", -1)])
        readings_coll.create_index([("source", 1), ("ingested_at", -1)])
        ensure_manifest_indexes(manifest_coll)

        summary = execute_backfill(
            readings_coll,
            manifest_coll,
            days=days,
            dirty_rate=dirty_rate,
            seed=seed,
            chunk_ticks=100,
            zones=zones,
            devices=devices,
        )
        elapsed = time.monotonic() - started
        status = "SKIPPED (already populated)" if summary.skipped else "COMPLETED"
        print(
            f"Backfill {status}: run_id={summary.run_id} days={summary.days} "
            f"ticks={summary.ticks} readings={summary.readings_written} "
            f"manifest_entries={summary.manifest_entries_written} "
            f"window={summary.window_start.isoformat()}..{summary.window_end.isoformat()} "
            f"elapsed={elapsed:.2f}s",
            flush=True,
        )
    finally:
        mongo_client.close()


if __name__ == "__main__":
    main()
