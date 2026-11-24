"""MySQL/MongoDB extractors, idempotent PostgreSQL Star Schema loader, and analytics SQL."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

import psycopg2
from psycopg2.extras import execute_values
import pymysql

from src.etl.models import (
    DqAuditRow,
    HourlyZoneFact,
    MasterCatalog,
    MasterCrop,
    MasterDevice,
    MasterZone,
)
from src.simulator.mongo_sink import connect_mongo_from_env
from src.spark.dosing_rules import DosingRecommendation, normalize_utc
from src.spark.processor import AlertEvent

SQL_ZONE_MOST_OUT_OF_RANGE = """
SELECT
    dz.zone_id,
    dz.zone_name,
    dc.crop_name,
    COALESCE(SUM(fzh.out_of_range_minutes_ph), 0) AS total_oor_ph_min,
    COALESCE(SUM(fzh.out_of_range_minutes_ec), 0) AS total_oor_ec_min,
    COALESCE(SUM(fzh.out_of_range_minutes_ph + fzh.out_of_range_minutes_ec), 0) AS total_oor_minutes,
    COALESCE(al.alert_count, 0) AS total_alerts
FROM dim_zone dz
JOIN dim_crop dc ON dz.crop_key = dc.crop_key
LEFT JOIN fact_zone_hourly fzh ON fzh.zone_key = dz.zone_key
LEFT JOIN (
    SELECT zone_key, COUNT(*) AS alert_count
    FROM fact_alert
    GROUP BY zone_key
) al ON al.zone_key = dz.zone_key
GROUP BY dz.zone_id, dz.zone_name, dc.crop_name, al.alert_count
ORDER BY total_oor_minutes DESC, total_alerts DESC, dz.zone_id ASC
""".strip()

SQL_RECOMMENDATIONS_PER_ZONE_PER_DAY = """
SELECT
    dt.date AS rec_date,
    dz.zone_id,
    dz.zone_name,
    COUNT(fr.rec_id) AS recommendation_count,
    COALESCE(SUM(fr.recommended_dose_ml), 0) AS total_dose_ml
FROM fact_recommendation fr
JOIN dim_zone dz ON fr.zone_key = dz.zone_key
JOIN dim_time dt ON fr.time_key = dt.time_key
GROUP BY dt.date, dz.zone_id, dz.zone_name
ORDER BY dt.date ASC, dz.zone_id ASC
""".strip()


def _time_key_from_utc(ts_utc: datetime) -> int:
    ts = normalize_utc(ts_utc)
    return ts.year * 1_000_000 + ts.month * 10_000 + ts.day * 100 + ts.hour


def load_master_catalog_from_mysql(
    host: Optional[str] = None,
    port: Optional[int] = None,
    user: Optional[str] = None,
    password: Optional[str] = None,
    database: Optional[str] = None,
) -> MasterCatalog:
    """Extract Crop, Zone, and active Device master data from MySQL greenhouse_master."""
    conn = pymysql.connect(
        host=host or os.getenv("MYSQL_HOST", "mysql"),
        port=int(port or os.getenv("MYSQL_PORT", "3306")),
        user=user or os.getenv("MYSQL_USER", "pid_user"),
        password=password or os.getenv("MYSQL_PASSWORD", "changeme_mysql_user"),
        database=database or os.getenv("MYSQL_DATABASE", "greenhouse_master"),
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


def extract_mongo_raw_by_source(
    sources: Sequence[str] = ("backfill", "live"),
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
        for src in sources:
            raw_by_source[src] = list(
                readings_coll.find({"source": src}, reading_projection).batch_size(10000)
            )
            manifest_by_source[src] = list(
                manifest_coll.find({"source": src}, manifest_projection).batch_size(2000)
            )
        return raw_by_source, manifest_by_source
    finally:
        client.close()


def connect_warehouse_from_env() -> Any:
    """Create a psycopg2 connection to PostgreSQL greenhouse_dw from environment settings."""
    return psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "postgres"),
        port=int(os.getenv("WAREHOUSE_PORT", "5432")),
        dbname=os.getenv("WAREHOUSE_DB", "greenhouse_dw"),
        user=os.getenv("WAREHOUSE_USER", "dw_user"),
        password=os.getenv("WAREHOUSE_PASSWORD", "changeme_dw_pass"),
        connect_timeout=5,
    )


class WarehouseLoader:
    """Idempotent PostgreSQL Star Schema and Data Quality Audit loader."""

    def __init__(self, conn: Optional[Any] = None) -> None:
        self._owns_conn = conn is None
        self._conn = conn if conn is not None else connect_warehouse_from_env()

    def close(self) -> None:
        if self._owns_conn and self._conn is not None and self._conn.closed == 0:
            self._conn.close()

    def _execute_upsert(
        self,
        sql: str,
        values: List[tuple],
        template: Optional[str] = None,
    ) -> int:
        if not values:
            return 0
        try:
            with self._conn.cursor() as cur:
                execute_values(cur, sql, values, template=template, page_size=500)
            self._conn.commit()
            return len(values)
        except Exception:
            self._conn.rollback()
            raise

    def sync_master_dimensions(self, catalog: MasterCatalog) -> Dict[str, Dict[str, int]]:
        """Upsert dim_crop, dim_zone, and dim_device idempotently and return surrogate keys."""
        crop_sql = """
            INSERT INTO dim_crop (
                crop_code, crop_name,
                ph_min, ph_max, ec_min, ec_max,
                water_temp_min, water_temp_max,
                air_temp_min, air_temp_max,
                humidity_min, humidity_max,
                updated_at
            ) VALUES %s
            ON CONFLICT (crop_code) DO UPDATE SET
                crop_name = EXCLUDED.crop_name,
                ph_min = EXCLUDED.ph_min,
                ph_max = EXCLUDED.ph_max,
                ec_min = EXCLUDED.ec_min,
                ec_max = EXCLUDED.ec_max,
                water_temp_min = EXCLUDED.water_temp_min,
                water_temp_max = EXCLUDED.water_temp_max,
                air_temp_min = EXCLUDED.air_temp_min,
                air_temp_max = EXCLUDED.air_temp_max,
                humidity_min = EXCLUDED.humidity_min,
                humidity_max = EXCLUDED.humidity_max,
                updated_at = NOW()
        """
        crop_values = [
            (
                c.crop_code,
                c.crop_name,
                c.ph_min,
                c.ph_max,
                c.ec_min,
                c.ec_max,
                c.water_temp_min,
                c.water_temp_max,
                c.air_temp_min,
                c.air_temp_max,
                c.humidity_min,
                c.humidity_max,
            )
            for c in catalog.crops
        ]
        self._execute_upsert(
            crop_sql,
            crop_values,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        )
        crop_keys = self._fetch_key_map("SELECT crop_code, crop_key FROM dim_crop")

        zone_sql = """
            INSERT INTO dim_zone (
                zone_id, zone_name, crop_key, reservoir_capacity_l, updated_at
            ) VALUES %s
            ON CONFLICT (zone_id) DO UPDATE SET
                zone_name = EXCLUDED.zone_name,
                crop_key = EXCLUDED.crop_key,
                reservoir_capacity_l = EXCLUDED.reservoir_capacity_l,
                updated_at = NOW()
        """
        zone_values = [
            (z.zone_id, z.zone_name, crop_keys[z.crop_code], z.reservoir_capacity_l)
            for z in catalog.zones
            if z.crop_code in crop_keys
        ]
        self._execute_upsert(
            zone_sql,
            zone_values,
            template="(%s, %s, %s, %s, NOW())",
        )
        zone_keys = self._fetch_key_map("SELECT zone_id, zone_key FROM dim_zone")

        device_sql = """
            INSERT INTO dim_device (
                device_id, device_type, zone_id, installed_at, updated_at
            ) VALUES %s
            ON CONFLICT (device_id) DO UPDATE SET
                device_type = EXCLUDED.device_type,
                zone_id = EXCLUDED.zone_id,
                installed_at = EXCLUDED.installed_at,
                updated_at = NOW()
        """
        device_values = [
            (d.device_id, d.device_type, d.zone_id, d.installed_at)
            for d in catalog.devices
        ]
        self._execute_upsert(
            device_sql,
            device_values,
            template="(%s, %s, %s, %s, NOW())",
        )
        device_keys = self._fetch_key_map("SELECT device_id, device_key FROM dim_device")

        return {
            "crops": crop_keys,
            "zones": zone_keys,
            "devices": device_keys,
        }

    def _fetch_key_map(self, sql: str) -> Dict[str, int]:
        with self._conn.cursor() as cur:
            cur.execute(sql)
            return {str(row[0]): int(row[1]) for row in cur.fetchall()}

    def upsert_dim_time(self, dim_time_rows: Sequence[Dict[str, Any]]) -> int:
        """Upsert hourly dim_time rows idempotently."""
        sql = """
            INSERT INTO dim_time (
                time_key, full_timestamp_utc, date, year, month, day, hour, day_of_week, is_daytime
            ) VALUES %s
            ON CONFLICT (time_key) DO UPDATE SET
                full_timestamp_utc = EXCLUDED.full_timestamp_utc,
                date = EXCLUDED.date,
                year = EXCLUDED.year,
                month = EXCLUDED.month,
                day = EXCLUDED.day,
                hour = EXCLUDED.hour,
                day_of_week = EXCLUDED.day_of_week,
                is_daytime = EXCLUDED.is_daytime
        """
        values = [
            (
                row["time_key"],
                row["full_timestamp_utc"],
                row["date"],
                row["year"],
                row["month"],
                row["day"],
                row["hour"],
                row["day_of_week"],
                row["is_daytime"],
            )
            for row in dim_time_rows
        ]
        return self._execute_upsert(sql, values)

    def upsert_dq_audit_summary(self, audit_rows: Sequence[DqAuditRow]) -> int:
        """Upsert Data Quality Audit reconciliation rows keyed by (run_id, source, dirty_type)."""
        sql = """
            INSERT INTO dq_audit_summary (
                run_id, source, dirty_type, injected_count, detected_count,
                remediation_strategy, detection_rate_pct, audited_at
            ) VALUES %s
            ON CONFLICT (run_id, source, dirty_type) DO UPDATE SET
                injected_count = EXCLUDED.injected_count,
                detected_count = EXCLUDED.detected_count,
                remediation_strategy = EXCLUDED.remediation_strategy,
                detection_rate_pct = EXCLUDED.detection_rate_pct,
                audited_at = EXCLUDED.audited_at
        """
        values = [
            (
                row.run_id,
                row.source,
                row.dirty_type,
                row.injected_count,
                row.detected_count,
                row.remediation_strategy,
                row.detection_rate_pct,
                row.audited_at,
            )
            for row in audit_rows
        ]
        return self._execute_upsert(sql, values)

    def upsert_fact_zone_hourly(
        self,
        facts: Sequence[HourlyZoneFact],
        zone_keys: Dict[str, int],
    ) -> int:
        """Upsert hourly aggregated Zone facts keyed by (zone_key, time_key)."""
        sql = """
            INSERT INTO fact_zone_hourly (
                zone_key, time_key,
                avg_ph, min_ph, max_ph, avg_ec, avg_water_temp,
                avg_air_temp, avg_humidity, avg_light_lux,
                total_dose_ml, pump_active_minutes,
                out_of_range_minutes_ph, out_of_range_minutes_ec,
                reading_count, updated_at
            ) VALUES %s
            ON CONFLICT (zone_key, time_key) DO UPDATE SET
                avg_ph = EXCLUDED.avg_ph,
                min_ph = EXCLUDED.min_ph,
                max_ph = EXCLUDED.max_ph,
                avg_ec = EXCLUDED.avg_ec,
                avg_water_temp = EXCLUDED.avg_water_temp,
                avg_air_temp = EXCLUDED.avg_air_temp,
                avg_humidity = EXCLUDED.avg_humidity,
                avg_light_lux = EXCLUDED.avg_light_lux,
                total_dose_ml = EXCLUDED.total_dose_ml,
                pump_active_minutes = EXCLUDED.pump_active_minutes,
                out_of_range_minutes_ph = EXCLUDED.out_of_range_minutes_ph,
                out_of_range_minutes_ec = EXCLUDED.out_of_range_minutes_ec,
                reading_count = EXCLUDED.reading_count,
                updated_at = NOW()
        """
        values = [
            (
                zone_keys[f.zone_id],
                f.time_key,
                f.avg_ph,
                f.min_ph,
                f.max_ph,
                f.avg_ec,
                f.avg_water_temp,
                f.avg_air_temp,
                f.avg_humidity,
                f.avg_light_lux,
                f.total_dose_ml,
                f.pump_active_minutes,
                f.out_of_range_minutes_ph,
                f.out_of_range_minutes_ec,
                f.reading_count,
            )
            for f in facts
            if f.zone_id in zone_keys
        ]
        return self._execute_upsert(
            sql,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        )

    def upsert_fact_alerts(
        self,
        alerts: Sequence[AlertEvent],
        zone_keys: Dict[str, int],
        crop_keys: Dict[str, int],
        device_keys: Dict[str, int],
    ) -> int:
        """Upsert historical Alert facts keyed by alert_id."""
        sql = """
            INSERT INTO fact_alert (
                alert_id, time_key, zone_key, crop_key, device_key,
                metric_name, observed_value, threshold_min, threshold_max,
                severity, triggered_at
            ) VALUES %s
            ON CONFLICT (alert_id) DO UPDATE SET
                time_key = EXCLUDED.time_key,
                zone_key = EXCLUDED.zone_key,
                crop_key = EXCLUDED.crop_key,
                device_key = EXCLUDED.device_key,
                metric_name = EXCLUDED.metric_name,
                observed_value = EXCLUDED.observed_value,
                threshold_min = EXCLUDED.threshold_min,
                threshold_max = EXCLUDED.threshold_max,
                severity = EXCLUDED.severity,
                triggered_at = EXCLUDED.triggered_at
        """
        values = [
            (
                a.alert_id,
                _time_key_from_utc(a.triggered_at),
                zone_keys[a.zone_id],
                crop_keys[a.crop_code],
                device_keys[a.device_id],
                a.metric_name,
                a.observed_value,
                a.threshold_min,
                a.threshold_max,
                a.severity,
                normalize_utc(a.triggered_at),
            )
            for a in alerts
            if a.zone_id in zone_keys and a.crop_code in crop_keys and a.device_id in device_keys
        ]
        return self._execute_upsert(sql, values)

    def upsert_fact_recommendations(
        self,
        recommendations: Sequence[DosingRecommendation],
        zone_keys: Dict[str, int],
        crop_keys: Dict[str, int],
        device_keys: Dict[str, int],
        zone_to_crop_code: Dict[str, str],
    ) -> int:
        """Upsert historical Dosing Recommendation facts keyed by rec_id."""
        sql = """
            INSERT INTO fact_recommendation (
                rec_id, time_key, zone_key, crop_key, pump_device_key,
                recommendation_type, trigger_metric, trigger_avg_value,
                threshold_min, threshold_max, sample_count, recommended_dose_ml,
                window_start, window_end, cooldown_until, created_at
            ) VALUES %s
            ON CONFLICT (rec_id) DO UPDATE SET
                time_key = EXCLUDED.time_key,
                zone_key = EXCLUDED.zone_key,
                crop_key = EXCLUDED.crop_key,
                pump_device_key = EXCLUDED.pump_device_key,
                recommendation_type = EXCLUDED.recommendation_type,
                trigger_metric = EXCLUDED.trigger_metric,
                trigger_avg_value = EXCLUDED.trigger_avg_value,
                threshold_min = EXCLUDED.threshold_min,
                threshold_max = EXCLUDED.threshold_max,
                sample_count = EXCLUDED.sample_count,
                recommended_dose_ml = EXCLUDED.recommended_dose_ml,
                window_start = EXCLUDED.window_start,
                window_end = EXCLUDED.window_end,
                cooldown_until = EXCLUDED.cooldown_until,
                created_at = EXCLUDED.created_at
        """
        values = []
        for r in recommendations:
            crop_code = zone_to_crop_code.get(r.zone_id)
            if (
                r.zone_id not in zone_keys
                or crop_code is None
                or crop_code not in crop_keys
                or r.pump_device_id not in device_keys
            ):
                continue
            values.append(
                (
                    r.rec_id,
                    _time_key_from_utc(r.created_at),
                    zone_keys[r.zone_id],
                    crop_keys[crop_code],
                    device_keys[r.pump_device_id],
                    r.recommendation_type,
                    r.trigger_metric,
                    r.trigger_avg_value,
                    r.threshold_min,
                    r.threshold_max,
                    r.sample_count,
                    r.recommended_dose_ml,
                    normalize_utc(r.window_start),
                    normalize_utc(r.window_end),
                    normalize_utc(r.cooldown_until),
                    normalize_utc(r.created_at),
                )
            )
        return self._execute_upsert(sql, values)
