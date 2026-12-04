"""MySQL master data and MongoDB raw telemetry extractors with bounded retries."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Type, TypeVar

import pymysql

from src.etl.models import MasterCatalog, MasterCrop, MasterDevice, MasterZone
from src.simulator.mongo_sink import connect_mongo_from_env
from src.spark.dosing_rules import normalize_utc

T = TypeVar("T")


def retry_connect(
    label: str,
    connect_fn: Callable[[], T],
    retryable_exceptions: Tuple[Type[BaseException], ...],
    max_attempts: int = 10,
) -> T:
    """Execute a connection/fetch function with bounded exponential backoff on transient errors."""
    delay = 1.0
    for attempt in range(1, max_attempts + 1):
        try:
            return connect_fn()
        except retryable_exceptions as exc:
            if attempt >= max_attempts:
                raise
            print(f"Waiting for {label} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)
    raise RuntimeError(f"Exhausted connection attempts for {label}")


def _fetch_master_catalog_once(
    host: str,
    port: int,
    user: str,
    password: str,
    database: str,
) -> MasterCatalog:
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
                    crop_code, crop_name,
                    ph_min, ph_max, ec_min, ec_max,
                    water_temp_min, water_temp_max,
                    air_temp_min, air_temp_max,
                    humidity_min, humidity_max
                FROM crops
                ORDER BY crop_code
                """
            )
            crop_rows = cur.fetchall()

            cur.execute(
                """
                SELECT zone_id, zone_name, crop_code, reservoir_capacity_l
                FROM zones
                ORDER BY zone_id
                """
            )
            zone_rows = cur.fetchall()

            cur.execute(
                """
                SELECT device_id, device_type, zone_id, installed_at
                FROM devices
                WHERE is_active = TRUE
                ORDER BY zone_id, device_id
                """
            )
            device_rows = cur.fetchall()
    finally:
        conn.close()

    crops = tuple(
        MasterCrop(
            crop_code=str(r["crop_code"]),
            crop_name=str(r["crop_name"]),
            ph_min=float(r["ph_min"]),
            ph_max=float(r["ph_max"]),
            ec_min=float(r["ec_min"]),
            ec_max=float(r["ec_max"]),
            water_temp_min=float(r["water_temp_min"]),
            water_temp_max=float(r["water_temp_max"]),
            air_temp_min=float(r["air_temp_min"]),
            air_temp_max=float(r["air_temp_max"]),
            humidity_min=float(r["humidity_min"]),
            humidity_max=float(r["humidity_max"]),
        )
        for r in crop_rows
    )
    zones = tuple(
        MasterZone(
            zone_id=str(r["zone_id"]),
            zone_name=str(r["zone_name"]),
            crop_code=str(r["crop_code"]),
            reservoir_capacity_l=float(r["reservoir_capacity_l"]),
        )
        for r in zone_rows
    )
    devices = tuple(
        MasterDevice(
            device_id=str(r["device_id"]),
            device_type=str(r["device_type"]),
            zone_id=str(r["zone_id"]),
            installed_at=normalize_utc(r["installed_at"])
            if isinstance(r["installed_at"], datetime)
            else datetime.now(timezone.utc),
        )
        for r in device_rows
    )
    if not crops or not zones or not devices:
        raise RuntimeError("MySQL greenhouse_master returned empty crops, zones, or devices")
    return MasterCatalog(crops=crops, zones=zones, devices=devices)


def load_master_catalog_from_mysql(
    host: Optional[str] = None,
    port: Optional[int] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    database: Optional[str] = None,
    max_attempts: int = 10,
) -> MasterCatalog:
    """Extract Crop, Zone, and active Device master data from MySQL with bounded retries."""
    resolved_host = host or os.getenv("MYSQL_HOST", "mysql")
    resolved_port = int(port or os.getenv("MYSQL_PORT", "3306"))
    resolved_user = user or os.getenv("MYSQL_USER", "pid_user")
    resolved_password = password or os.getenv("MYSQL_PASSWORD", "changeme_mysql_user")
    resolved_db = database or os.getenv("MYSQL_DATABASE", "greenhouse_master")

    return retry_connect(
        f"MySQL {resolved_host}:{resolved_port}",
        lambda: _fetch_master_catalog_once(
            resolved_host, resolved_port, resolved_user, resolved_password, resolved_db
        ),
        (pymysql.MySQLError, OSError),
        max_attempts=max_attempts,
    )


def extract_mongo_raw_by_source(
    sources: Sequence[str] = ("backfill", "live"),
    watermarks: Optional[Dict[str, Tuple[Optional[str], Optional[datetime]]]] = None,
    overlap_minutes: int = 15,
) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, List[Dict[str, Any]]]]:
    """Extract Telemetry Readings and Ground-Truth Manifest documents grouped by source."""
    readings_coll_name = os.getenv("MONGO_COLLECTION_READINGS", "sensor_readings")
    manifest_coll_name = os.getenv("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest")
    reading_projection = {
        "_id": 0,
        "device_id": 1,
        "device_type": 1,
        "zone_id": 1,
        "timestamp": 1,
        "data": 1,
        "source": 1,
        "ingested_at": 1,
    }
    manifest_projection = {
        "_id": 0,
        "run_id": 1,
        "source": 1,
        "dirty_type": 1,
        "zone_id": 1,
        "injected_count": 1,
    }

    client, db = connect_mongo_from_env()
    try:
        readings_coll = db[readings_coll_name]
        manifest_coll = db[manifest_coll_name]
        raw_by_source: Dict[str, List[Dict[str, Any]]] = {}
        manifest_by_source: Dict[str, List[Dict[str, Any]]] = {}
        wm_map = watermarks or {}
        for src in sources:
            wm = wm_map.get(src)
            if src == "backfill" and wm is not None and wm[0]:
                run_ids = [
                    str(r)
                    for r in manifest_coll.distinct("run_id", {"source": "backfill"})
                    if r
                ]
                if run_ids and set(run_ids) == {wm[0]}:
                    raw_by_source[src] = []
                    manifest_by_source[src] = []
                    continue

            reading_query: Dict[str, Any] = {"source": src}
            manifest_query: Dict[str, Any] = {"source": src}
            if src == "live" and wm is not None and wm[1] is not None:
                since_utc = (
                    normalize_utc(wm[1]) - timedelta(minutes=overlap_minutes)
                ).replace(minute=0, second=0, microsecond=0)
                reading_query["ingested_at"] = {"$gte": since_utc}
                manifest_query["window_start"] = {"$gte": since_utc}

            raw_by_source[src] = list(
                readings_coll.find(reading_query, reading_projection).batch_size(10000)
            )
            manifest_by_source[src] = list(
                manifest_coll.find(manifest_query, manifest_projection).batch_size(2000)
            )
        return raw_by_source, manifest_by_source
    finally:
        client.close()
