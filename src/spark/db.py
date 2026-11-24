"""MySQL Crop threshold repository and PostgreSQL serving sink for Spark streaming (Python 3.8+)."""

from __future__ import annotations

import os
import time
from typing import Any, Callable, Dict, List, Optional, TypeVar

import psycopg2
from psycopg2.extras import execute_values
import pymysql

from src.spark.processor import (
    AlertEvent,
    CropThresholds,
    OutOfRangeMinute,
    ZoneWindowAggregate,
)

T = TypeVar("T")


def _retry_until_ready(label: str, fn: Callable[[], T]) -> T:
    delay = 1.0
    while True:
        try:
            return fn()
        except Exception as exc:
            print(f"Waiting for {label} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)


class CropThresholdRepository:
    """Loads Zone -> Crop thresholds from MySQL with a short TTL cache."""

    def __init__(self, ttl_seconds: float = 30.0) -> None:
        self.ttl_seconds = ttl_seconds
        self._cache: Dict[str, CropThresholds] = {}
        self._last_loaded_mono: float = 0.0

        self._host = os.getenv("MYSQL_HOST", "mysql")
        self._port = int(os.getenv("MYSQL_PORT", "3306"))
        self._user = os.getenv("MYSQL_USER", "pid_user")
        self._password = os.getenv("MYSQL_PASSWORD", "changeme_mysql_user")
        self._database = os.getenv("MYSQL_DATABASE", "greenhouse_master")

    def _fetch_from_mysql(self) -> Dict[str, CropThresholds]:
        conn = pymysql.connect(
            host=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            database=self._database,
            connect_timeout=5,
            cursorclass=pymysql.cursors.DictCursor,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        z.zone_id,
                        c.crop_code,
                        c.ph_min, c.ph_max,
                        c.ec_min, c.ec_max,
                        c.water_temp_min, c.water_temp_max,
                        c.air_temp_min, c.air_temp_max,
                        c.humidity_min, c.humidity_max
                    FROM zones z
                    JOIN crops c ON z.crop_code = c.crop_code
                    """
                )
                rows = cur.fetchall()
        finally:
            conn.close()

        return {
            row["zone_id"]: CropThresholds(
                zone_id=row["zone_id"],
                crop_code=row["crop_code"],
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
            )
            for row in rows
        }

    def get_thresholds(self) -> Dict[str, CropThresholds]:
        """Return cached Zone thresholds, refreshing from MySQL after ttl_seconds."""
        now_mono = time.monotonic()
        if not self._cache:
            self._cache = _retry_until_ready(
                f"MySQL {self._host}:{self._port}",
                self._fetch_from_mysql,
            )
            self._last_loaded_mono = now_mono
            return self._cache

        if (now_mono - self._last_loaded_mono) >= self.ttl_seconds:
            try:
                self._cache = self._fetch_from_mysql()
                self._last_loaded_mono = now_mono
            except Exception as exc:
                print(f"Threshold refresh failed, using cached values: {exc}", flush=True)
        return self._cache


class PostgresServingSink:
    """Idempotent PostgreSQL sink for real-time Spark serving tables."""

    def __init__(self) -> None:
        self._host = os.getenv("WAREHOUSE_HOST", "postgres")
        self._port = int(os.getenv("WAREHOUSE_PORT", "5432"))
        self._dbname = os.getenv("WAREHOUSE_DB", "greenhouse_dw")
        self._user = os.getenv("WAREHOUSE_USER", "dw_user")
        self._password = os.getenv("WAREHOUSE_PASSWORD", "changeme_dw_pass")
        self._conn: Optional[Any] = None

    def _ensure_connection(self) -> Any:
        if self._conn is not None and self._conn.closed == 0:
            return self._conn

        def _connect() -> Any:
            return psycopg2.connect(
                host=self._host,
                port=self._port,
                dbname=self._dbname,
                user=self._user,
                password=self._password,
                connect_timeout=5,
            )

        self._conn = _retry_until_ready(f"PostgreSQL {self._host}:{self._port}/{self._dbname}", _connect)
        return self._conn

    def _execute_upsert(self, sql: str, values: List[tuple]) -> None:
        if not values:
            return
        conn = self._ensure_connection()
        try:
            with conn.cursor() as cur:
                execute_values(cur, sql, values, page_size=200)
            conn.commit()
        except Exception:
            conn.rollback()
            self._conn = None
            raise

    def upsert_zone_aggregates(self, aggregates: List[ZoneWindowAggregate]) -> None:
        sql = """
            INSERT INTO rt_zone_aggregates (
                zone_id, window_size_min, window_start, window_end,
                avg_ph, avg_ec, avg_water_temp, avg_air_temp,
                avg_humidity, avg_light_lux, sample_count, updated_at
            ) VALUES %s
            ON CONFLICT (zone_id, window_size_min, window_start) DO UPDATE SET
                window_end = EXCLUDED.window_end,
                avg_ph = EXCLUDED.avg_ph,
                avg_ec = EXCLUDED.avg_ec,
                avg_water_temp = EXCLUDED.avg_water_temp,
                avg_air_temp = EXCLUDED.avg_air_temp,
                avg_humidity = EXCLUDED.avg_humidity,
                avg_light_lux = EXCLUDED.avg_light_lux,
                sample_count = EXCLUDED.sample_count,
                updated_at = NOW()
        """
        values = [
            (
                a.zone_id,
                a.window_size_min,
                a.window_start,
                a.window_end,
                a.avg_ph,
                a.avg_ec,
                a.avg_water_temp,
                a.avg_air_temp,
                a.avg_humidity,
                a.avg_light_lux,
                a.sample_count,
            )
            for a in aggregates
        ]
        # Append NOW() via SQL template per row
        sql_with_now = sql.replace(
            ") VALUES %s",
            ") VALUES %s",
        )
        template = "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())"
        conn = self._ensure_connection()
        if not values:
            return
        try:
            with conn.cursor() as cur:
                execute_values(cur, sql_with_now, values, template=template, page_size=200)
            conn.commit()
        except Exception:
            conn.rollback()
            self._conn = None
            raise

    def upsert_alerts(self, alerts: List[AlertEvent]) -> None:
        sql = """
            INSERT INTO rt_alerts (
                alert_id, zone_id, device_id, crop_code, metric_name,
                observed_value, threshold_min, threshold_max, severity, triggered_at
            ) VALUES %s
            ON CONFLICT (alert_id) DO UPDATE SET
                observed_value = EXCLUDED.observed_value,
                threshold_min = EXCLUDED.threshold_min,
                threshold_max = EXCLUDED.threshold_max,
                severity = EXCLUDED.severity,
                triggered_at = EXCLUDED.triggered_at
        """
        values = [
            (
                a.alert_id,
                a.zone_id,
                a.device_id,
                a.crop_code,
                a.metric_name,
                a.observed_value,
                a.threshold_min,
                a.threshold_max,
                a.severity,
                a.triggered_at,
            )
            for a in alerts
        ]
        self._execute_upsert(sql, values)

    def upsert_out_of_range_minutes(self, rows: List[OutOfRangeMinute]) -> None:
        if not rows:
            return
        sql = """
            INSERT INTO rt_out_of_range_minutes (
                zone_id, bucket_minute, ph_out_of_range, ec_out_of_range, updated_at
            ) VALUES %s
            ON CONFLICT (zone_id, bucket_minute) DO UPDATE SET
                ph_out_of_range = rt_out_of_range_minutes.ph_out_of_range OR EXCLUDED.ph_out_of_range,
                ec_out_of_range = rt_out_of_range_minutes.ec_out_of_range OR EXCLUDED.ec_out_of_range,
                updated_at = NOW()
        """
        values = [
            (r.zone_id, r.bucket_minute, r.ph_out_of_range, r.ec_out_of_range)
            for r in rows
        ]
        conn = self._ensure_connection()
        try:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    sql,
                    values,
                    template="(%s, %s, %s, %s, NOW())",
                    page_size=200,
                )
            conn.commit()
        except Exception:
            conn.rollback()
            self._conn = None
            raise

    def close(self) -> None:
        if self._conn is not None and self._conn.closed == 0:
            self._conn.close()
