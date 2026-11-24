"""Historical 7-day backfill generator and MySQL catalog loader (ADR-0004)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import os
import time
from typing import Any

from src.simulator.catalog import (
    DEFAULT_DEVICES,
    DEFAULT_ZONES,
    CropProfile,
    DeviceSpec,
    ZoneSpec,
    build_manifest_entries,
)
from src.simulator.generator import GreenhouseSimulator
from src.simulator.mongo_sink import MongoManifestSink

DEFAULT_DRIFT_INTENSITY: dict[str, float] = {
    zone.zone_id: zone.drift_intensity for zone in DEFAULT_ZONES
}


@dataclass(frozen=True)
class BackfillSummary:
    """Outcome statistics from a historical backfill execution."""

    run_id: str
    days: int
    ticks: int
    readings_written: int
    manifest_entries_written: int
    window_start: datetime
    window_end: datetime
    skipped: bool


def _fetch_catalog_once(
    host: str,
    port: int,
    user: str,
    password: str,
    database: str,
    drift_map: dict[str, float],
) -> tuple[tuple[ZoneSpec, ...], tuple[DeviceSpec, ...]]:
    import pymysql

    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        connect_timeout=5,
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    z.zone_id, z.zone_name,
                    c.crop_code, c.crop_name,
                    c.ph_min, c.ph_max,
                    c.ec_min, c.ec_max,
                    c.water_temp_min, c.water_temp_max,
                    c.air_temp_min, c.air_temp_max,
                    c.humidity_min, c.humidity_max
                FROM zones z
                JOIN crops c ON z.crop_code = c.crop_code
                ORDER BY z.zone_id
                """
            )
            zone_rows = cur.fetchall()
            cur.execute(
                """
                SELECT device_id, device_type, zone_id
                FROM devices
                WHERE is_active = TRUE
                ORDER BY zone_id, device_id
                """
            )
            device_rows = cur.fetchall()
    finally:
        conn.close()

    zones = tuple(
        ZoneSpec(
            zone_id=row["zone_id"],
            zone_name=row["zone_name"],
            crop=CropProfile(
                crop_code=row["crop_code"],
                crop_name=row["crop_name"],
                ph_min=float(row["ph_min"]),
                ph_max=float(row["ph_max"]),
                ec_min=float(row["ec_min"]),
                ec_max=float(row["ec_max"]),
                water_temp_min=float(row["water_temp_min"]),
                water_temp_max=float(row["water_temp_max"]),
                air_temp_min=float(row["air_temp_min"]),
                air_temp_max=float(row["air_temp_max"]),
                humidity_min=float(row["humidity_min"]),
                humidity_max=float(row["humidity_max"]),
            ),
            drift_intensity=drift_map.get(row["zone_id"], 1.0),
        )
        for row in zone_rows
    )
    devices = tuple(
        DeviceSpec(
            device_id=row["device_id"],
            device_type=row["device_type"],
            zone_id=row["zone_id"],
        )
        for row in device_rows
    )
    if not zones or not devices:
        raise RuntimeError("MySQL master catalog returned empty Zones or Devices")
    return zones, devices


def load_catalog_from_mysql(
    drift_by_zone: dict[str, float] | None = None,
    max_attempts: int = 20,
) -> tuple[tuple[ZoneSpec, ...], tuple[DeviceSpec, ...]]:
    """Load Zone, Crop thresholds, and active Devices from MySQL with bounded transient retry."""
    import pymysql

    host = os.getenv("MYSQL_HOST", "mysql")
    port = int(os.getenv("MYSQL_PORT", "3306"))
    user = os.getenv("MYSQL_USER", "pid_user")
    password = os.getenv("MYSQL_PASSWORD", "changeme_mysql_user")
    database = os.getenv("MYSQL_DATABASE", "greenhouse_master")
    drift_map = DEFAULT_DRIFT_INTENSITY if drift_by_zone is None else drift_by_zone

    delay = 1.0
    for attempt in range(1, max_attempts + 1):
        try:
            return _fetch_catalog_once(host, port, user, password, database, drift_map)
        except (pymysql.MySQLError, OSError) as exc:
            if attempt >= max_attempts:
                raise
            print(f"Waiting for MySQL catalog {host}:{port} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)

    raise RuntimeError(f"Unable to load MySQL catalog from {host}:{port}")


def execute_backfill(
    readings_collection: Any,
    manifest_collection: Any,
    *,
    days: int = 7,
    dirty_rate: float = 0.05,
    end_utc: datetime | None = None,
    seed: int = 20260601,
    chunk_ticks: int = 100,
    zones: tuple[ZoneSpec, ...] = DEFAULT_ZONES,
    devices: tuple[DeviceSpec, ...] = DEFAULT_DEVICES,
    run_id: str | None = None,
) -> BackfillSummary:
    """Generate and persist 1-minute historical backfill readings + Ground-Truth Manifest idempotently."""
    if days < 1:
        raise ValueError(f"days must be >= 1, got {days}")
    if chunk_ticks < 1:
        raise ValueError(f"chunk_ticks must be >= 1, got {chunk_ticks}")
    if not 0.0 <= dirty_rate <= 1.0:
        raise ValueError(f"dirty_rate must be between 0.0 and 1.0, got {dirty_rate}")
    if not zones or not devices:
        raise ValueError("zones and devices must be non-empty")

    aligned_end = (end_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
        second=0, microsecond=0
    )
    start_utc = aligned_end - timedelta(days=days)
    total_ticks = days * 1440
    last_tick_utc = start_utc + timedelta(minutes=total_ticks - 1)
    expected_min_docs = total_ticks * len(devices)

    existing_manifest = manifest_collection.count_documents({"source": "backfill"})
    existing_readings = readings_collection.count_documents({"source": "backfill"})
    manifest_satisfied = (dirty_rate == 0.0) or (existing_manifest > 0)
    if manifest_satisfied and existing_readings >= expected_min_docs:
        return BackfillSummary(
            run_id=run_id or "existing-backfill",
            days=days,
            ticks=total_ticks,
            readings_written=existing_readings,
            manifest_entries_written=existing_manifest,
            window_start=start_utc,
            window_end=last_tick_utc,
            skipped=True,
        )

    # Clean partial backfill artifacts before regenerating so retries never mix runs or touch live data.
    if existing_readings > 0 or existing_manifest > 0:
        readings_collection.delete_many({"source": "backfill"})
        manifest_collection.delete_many({"source": "backfill"})

    sim = GreenhouseSimulator(
        dirty_rate=dirty_rate,
        seed=seed,
        source="backfill",
        run_id=run_id,
        zones=zones,
        devices=devices,
    )
    ingested_at = datetime.now(timezone.utc)
    dirty_totals: dict[tuple[str, str], int] = {}
    chunk: list[dict[str, Any]] = []
    readings_written = 0

    for tick_idx in range(total_ticks):
        tick_ts = start_utc + timedelta(minutes=tick_idx)
        batch = sim.step(tick_ts, dt_seconds=60.0)
        for reading in batch.readings:
            chunk.append({**reading, "ingested_at": ingested_at, "source": "backfill"})
        for entry in batch.manifest_entries:
            key = (entry.dirty_type, entry.zone_id)
            dirty_totals[key] = dirty_totals.get(key, 0) + entry.injected_count

        if (tick_idx + 1) % chunk_ticks == 0 and chunk:
            readings_collection.insert_many(chunk, ordered=False)
            readings_written += len(chunk)
            chunk.clear()

    if chunk:
        readings_collection.insert_many(chunk, ordered=False)
        readings_written += len(chunk)
        chunk.clear()

    manifest_entries = build_manifest_entries(
        dirty_totals,
        run_id=sim.run_id,
        source="backfill",
        window_start=start_utc,
        window_end=last_tick_utc,
    )
    MongoManifestSink(manifest_collection).write_manifest(manifest_entries)

    return BackfillSummary(
        run_id=sim.run_id,
        days=days,
        ticks=total_ticks,
        readings_written=readings_written,
        manifest_entries_written=len(manifest_entries),
        window_start=start_utc,
        window_end=last_tick_utc,
        skipped=False,
    )
