"""MySQL Crop threshold/Device repositories and PostgreSQL serving sink (Python 3.8+)."""

from __future__ import annotations

from datetime import datetime
import os
import time
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar

import psycopg2
from psycopg2.extras import execute_values
import pymysql

from src.spark.dosing_rules import DosingRecommendation, normalize_utc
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
    """Loads Zone -> Crop thresholds and pump Devices from MySQL with a short TTL cache."""

    def __init__(
        self,
        ttl_seconds: float = 30.0,
        fetcher: Optional[Callable[[], Dict[str, CropThresholds]]] = None,
        pump_fetcher: Optional[Callable[[], Dict[str, str]]] = None,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        self.ttl_seconds = ttl_seconds
        self._fetcher = fetcher
        self._pump_fetcher = pump_fetcher
        self._clock = clock or time.monotonic
        self._cache: Dict[str, CropThresholds] = {}
        self._last_loaded_mono: float = 0.0
        self._pump_cache: Dict[str, str] = {}
        self._pump_last_loaded_mono: float = 0.0

        self._host = os.getenv("MYSQL_HOST", "mysql")
        self._port = int(os.getenv("MYSQL_PORT", "3306"))
        self._user = os.getenv("MYSQL_USER", "pid_user")
        self._password = os.getenv("MYSQL_PASSWORD", "changeme_mysql_user")
        self._database = os.getenv("MYSQL_DATABASE", "greenhouse_master")

    def _connect_mysql(self) -> Any:
        return pymysql.connect(
            host=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            database=self._database,
            connect_timeout=5,
            cursorclass=pymysql.cursors.DictCursor,
        )

    def _fetch_from_mysql(self) -> Dict[str, CropThresholds]:
        conn = self._connect_mysql()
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

    def _fetch_pumps_from_mysql(self) -> Dict[str, str]:
        conn = self._connect_mysql()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT zone_id, device_id
                    FROM devices
                    WHERE device_type = 'pump' AND is_active = TRUE
                    ORDER BY device_id
                    """
                )
                rows = cur.fetchall()
        finally:
            conn.close()

        pumps: Dict[str, str] = {}
        for row in rows:
            pumps.setdefault(row["zone_id"], row["device_id"])
        return pumps

    def _refresh_cache(
        self,
        cache: Dict[str, T],
        last_loaded: float,
        fetch_fn: Callable[[], Dict[str, T]],
        label: str,
    ) -> Tuple[Dict[str, T], float]:
        now_mono = self._clock()
        if last_loaded == 0.0:
            loaded = _retry_until_ready(f"MySQL {self._host}:{self._port} ({label})", fetch_fn)
            return loaded, now_mono
        if (now_mono - last_loaded) >= self.ttl_seconds:
            try:
                loaded = fetch_fn()
                return loaded, now_mono
            except Exception as exc:
                print(f"{label} refresh failed, using cached values: {exc}", flush=True)
        return cache, last_loaded

    def get_thresholds(self) -> Dict[str, CropThresholds]:
        """Return cached Zone thresholds, refreshing from MySQL after ttl_seconds."""
        self._cache, self._last_loaded_mono = self._refresh_cache(
            self._cache,
            self._last_loaded_mono,
            self._fetcher or self._fetch_from_mysql,
            "Threshold",
        )
        return self._cache

    def get_pump_devices(self) -> Dict[str, str]:
        """Return cached Zone -> active pump device_id mapping from MySQL."""
        self._pump_cache, self._pump_last_loaded_mono = self._refresh_cache(
            self._pump_cache,
            self._pump_last_loaded_mono,
            self._pump_fetcher or self._fetch_pumps_from_mysql,
            "Pump device",
        )
        return self._pump_cache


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

        self._conn = _retry_until_ready(
            f"PostgreSQL {self._host}:{self._port}/{self._dbname}",
            _connect,
        )
        return self._conn

    def _reset_connection(self, conn: Any) -> None:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
        self._conn = None

    def _with_cursor(self, op: Callable[[Any], T]) -> T:
        conn = self._ensure_connection()
        try:
            with conn.cursor() as cur:
                result = op(cur)
            conn.commit()
            return result
        except Exception:
            self._reset_connection(conn)
            raise

    def fetch_one(self, sql: str, params: Tuple[Any, ...]) -> Optional[Tuple[Any, ...]]:
        """Execute a parameterized SELECT query and return the first row if present."""

        def _op(cur: Any) -> Optional[Tuple[Any, ...]]:
            cur.execute(sql, params)
            return cur.fetchone()

        return self._with_cursor(_op)

    def fetch_all(self, sql: str, params: Tuple[Any, ...] = ()) -> List[Tuple[Any, ...]]:
        """Execute a parameterized SELECT query and return all rows."""

        def _op(cur: Any) -> List[Tuple[Any, ...]]:
            cur.execute(sql, params)
            return list(cur.fetchall())

        return self._with_cursor(_op)

    def execute(self, sql: str, params: Tuple[Any, ...]) -> None:
        """Execute a single parameterized write statement and commit immediately."""
        self._with_cursor(lambda cur: cur.execute(sql, params))

    def _execute_upsert(
        self,
        sql: str,
        values: List[tuple],
        template: Optional[str] = None,
    ) -> None:
        if not values:
            return
        self._with_cursor(
            lambda cur: execute_values(cur, sql, values, template=template, page_size=200)
        )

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
            WHERE EXCLUDED.sample_count >= rt_zone_aggregates.sample_count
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
        self._execute_upsert(
            sql,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        )

    def upsert_alerts(self, alerts: List[AlertEvent]) -> None:
        sql = """
            INSERT INTO rt_alerts (
                alert_id, zone_id, device_id, crop_code, metric_name,
                observed_value, threshold_min, threshold_max, severity, triggered_at
            ) VALUES %s
            ON CONFLICT (alert_id) DO UPDATE SET
                observed_value = CASE
                    WHEN rt_alerts.severity = 'high' AND EXCLUDED.severity <> 'high'
                    THEN rt_alerts.observed_value
                    ELSE EXCLUDED.observed_value
                END,
                threshold_min = EXCLUDED.threshold_min,
                threshold_max = EXCLUDED.threshold_max,
                severity = CASE
                    WHEN rt_alerts.severity = 'high' OR EXCLUDED.severity = 'high'
                    THEN 'high'
                    ELSE EXCLUDED.severity
                END,
                triggered_at = CASE
                    WHEN rt_alerts.severity = 'high' AND EXCLUDED.severity <> 'high'
                    THEN rt_alerts.triggered_at
                    ELSE EXCLUDED.triggered_at
                END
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
        self._execute_upsert(sql, values, template="(%s, %s, %s, %s, NOW())")

    def upsert_recommendations(self, recommendations: List[DosingRecommendation]) -> None:
        """Persist generated Dosing Recommendation rows into rt_recommendations idempotently."""
        sql = """
            INSERT INTO rt_recommendations (
                rec_id, zone_id, pump_device_id, recommendation_type,
                trigger_metric, trigger_avg_value, threshold_min, threshold_max,
                sample_count, window_start, window_end, recommended_dose_ml,
                cooldown_until, created_at
            ) VALUES %s
            ON CONFLICT (rec_id) DO NOTHING
        """
        values = [
            (
                r.rec_id,
                r.zone_id,
                r.pump_device_id,
                r.recommendation_type,
                r.trigger_metric,
                r.trigger_avg_value,
                r.threshold_min,
                r.threshold_max,
                r.sample_count,
                r.window_start,
                r.window_end,
                r.recommended_dose_ml,
                r.cooldown_until,
                r.created_at,
            )
            for r in recommendations
        ]
        self._execute_upsert(sql, values)

    def close(self) -> None:
        if self._conn is not None and self._conn.closed == 0:
            self._conn.close()


class PostgresCooldownStore:
    """PostgreSQL-backed CooldownStore persisted in rt_recommendation_cooldown."""

    def __init__(self, sink: PostgresServingSink) -> None:
        self._sink = sink
        self._batch_cache: Optional[Dict[Tuple[str, str], datetime]] = None

    def prefetch_all(self) -> Dict[Tuple[str, str], datetime]:
        """Load all Cooldown rows into a per-microbatch cache in a single query."""
        rows = self._sink.fetch_all(
            """
            SELECT zone_id, recommendation_type, cooldown_until
            FROM rt_recommendation_cooldown
            """
        )
        cache: Dict[Tuple[str, str], datetime] = {}
        for zone_id, rec_type, cooldown_until in rows:
            if cooldown_until is not None:
                cache[(str(zone_id), str(rec_type))] = normalize_utc(cooldown_until)
        self._batch_cache = cache
        return cache

    def clear_cache(self) -> None:
        """Clear the per-microbatch Cooldown prefetch cache."""
        self._batch_cache = None

    def get_cooldown_until(self, zone_id: str, recommendation_type: str) -> Optional[datetime]:
        """Fetch active Cooldown expiry timestamp from cache or PostgreSQL, or None."""
        if self._batch_cache is not None:
            return self._batch_cache.get((zone_id, recommendation_type))
        row = self._sink.fetch_one(
            """
            SELECT cooldown_until
            FROM rt_recommendation_cooldown
            WHERE zone_id = %s AND recommendation_type = %s
            """,
            (zone_id, recommendation_type),
        )
        if row is None or row[0] is None:
            return None
        return normalize_utc(row[0])

    def set_cooldown_until(
        self,
        zone_id: str,
        recommendation_type: str,
        cooldown_until: datetime,
    ) -> None:
        """Upsert Cooldown expiry timestamp in PostgreSQL so restarts preserve state."""
        normalized_until = normalize_utc(cooldown_until)
        self._sink.execute(
            """
            INSERT INTO rt_recommendation_cooldown (
                zone_id, recommendation_type, cooldown_until, updated_at
            ) VALUES (%s, %s, %s, NOW())
            ON CONFLICT (zone_id, recommendation_type) DO UPDATE SET
                cooldown_until = EXCLUDED.cooldown_until,
                updated_at = NOW()
            """,
            (zone_id, recommendation_type, normalized_until),
        )
        if self._batch_cache is not None:
            self._batch_cache[(zone_id, recommendation_type)] = normalized_until
