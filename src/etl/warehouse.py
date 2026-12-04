"""Idempotent PostgreSQL Star Schema loader and Kriteria #3 analytical SQL."""

from __future__ import annotations

from datetime import datetime
import logging
import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

import psycopg2
from psycopg2.extras import execute_values

from src.etl.models import (
    DimTimeRow,
    DimensionKeys,
    DqAuditRow,
    HourlyZoneFact,
    MasterCatalog,
    StarSchemaBundle,
    time_key_from_utc,
)
from src.etl.sources import retry_connect
from src.spark.dosing_rules import DosingRecommendation, normalize_utc
from src.spark.processor import AlertEvent

logger = logging.getLogger(__name__)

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


def connect_warehouse_from_env(max_attempts: int = 10) -> Any:
    """Create a psycopg2 connection to PostgreSQL greenhouse_dw with bounded retry."""
    host = os.getenv("WAREHOUSE_HOST", "postgres")
    port = int(os.getenv("WAREHOUSE_PORT", "5432"))
    dbname = os.getenv("WAREHOUSE_DB", "greenhouse_dw")
    user = os.getenv("WAREHOUSE_USER", "dw_user")
    password = os.getenv("WAREHOUSE_PASSWORD", "changeme_dw_pass")

    return retry_connect(
        f"PostgreSQL {host}:{port}/{dbname}",
        lambda: psycopg2.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=password,
            connect_timeout=5,
        ),
        (psycopg2.OperationalError, OSError),
        max_attempts=max_attempts,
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
        commit: bool = True,
    ) -> int:
        if not values:
            return 0
        try:
            with self._conn.cursor() as cur:
                execute_values(cur, sql, values, template=template, page_size=500)
            if commit:
                self._conn.commit()
            return len(values)
        except Exception:
            if commit:
                self._conn.rollback()
            raise

    def sync_master_dimensions(self, catalog: MasterCatalog) -> DimensionKeys:
        """Upsert dim_crop, dim_zone, and dim_device atomically and return surrogate keys."""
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

        try:
            self._execute_upsert(
                crop_sql,
                crop_values,
                template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
                commit=False,
            )
            crop_keys = self._fetch_key_map("SELECT crop_code, crop_key FROM dim_crop")

            zone_values = [
                (z.zone_id, z.zone_name, crop_keys[z.crop_code], z.reservoir_capacity_l)
                for z in catalog.zones
                if z.crop_code in crop_keys
            ]
            dropped_zones = len(catalog.zones) - len(zone_values)
            if dropped_zones > 0:
                logger.warning(
                    "sync_master_dimensions dropped_unmapped_rows=%d for dim_zone (missing crop_code)",
                    dropped_zones,
                )
            self._execute_upsert(
                zone_sql,
                zone_values,
                template="(%s, %s, %s, %s, NOW())",
                commit=False,
            )
            zone_keys = self._fetch_key_map("SELECT zone_id, zone_key FROM dim_zone")

            self._execute_upsert(
                device_sql,
                device_values,
                template="(%s, %s, %s, %s, NOW())",
                commit=False,
            )
            device_keys = self._fetch_key_map("SELECT device_id, device_key FROM dim_device")
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise

        return DimensionKeys(crops=crop_keys, zones=zone_keys, devices=device_keys)

    def _fetch_key_map(self, sql: str) -> Dict[str, int]:
        with self._conn.cursor() as cur:
            cur.execute(sql)
            return {str(row[0]): int(row[1]) for row in cur.fetchall()}

    def fetch_dimension_keys(self) -> DimensionKeys:
        """Fetch existing surrogate keys for dim_crop, dim_zone, and dim_device."""
        crop_keys = self._fetch_key_map("SELECT crop_code, crop_key FROM dim_crop")
        zone_keys = self._fetch_key_map("SELECT zone_id, zone_key FROM dim_zone")
        device_keys = self._fetch_key_map("SELECT device_id, device_key FROM dim_device")
        return DimensionKeys(crops=crop_keys, zones=zone_keys, devices=device_keys)

    def prune_realtime_tables(self, retention_hours: int = 48) -> Dict[str, int]:
        """Delete expired rows from Spark serving rt_* tables in a single transaction."""
        targets = (
            ("rt_zone_aggregates", "window_end"),
            ("rt_alerts", "triggered_at"),
            ("rt_out_of_range_minutes", "bucket_minute"),
            ("rt_recommendations", "created_at"),
        )
        deleted: Dict[str, int] = {}
        try:
            with self._conn.cursor() as cur:
                for table_name, ts_col in targets:
                    cur.execute(
                        f"DELETE FROM {table_name} WHERE {ts_col} < NOW() - (%s * INTERVAL '1 hour')",
                        (retention_hours,),
                    )
                    deleted[table_name] = max(0, int(cur.rowcount or 0))
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return deleted

    def get_etl_watermark(
        self,
        source: str,
    ) -> Optional[Tuple[Optional[str], Optional[datetime]]]:
        """Return (last_run_id, last_ingested_at) for a source, or None if not recorded."""
        try:
            with self._conn.cursor() as cur:
                cur.execute(
                    "SELECT last_run_id, last_ingested_at FROM etl_watermark WHERE source = %s",
                    (source,),
                )
                row = cur.fetchone()
        except Exception as exc:
            logger.warning("get_etl_watermark failed for source=%s: %s", source, exc)
            try:
                self._conn.rollback()
            except Exception:
                pass
            return None
        if row is None:
            return None
        last_run_id = str(row[0]) if row[0] is not None else None
        last_ingested_at = normalize_utc(row[1]) if row[1] is not None else None
        return last_run_id, last_ingested_at

    def upsert_etl_watermark(
        self,
        source: str,
        last_run_id: Optional[str],
        last_ingested_at: Optional[datetime],
        commit: bool = True,
    ) -> None:
        """Persist incremental ETL watermark monotonically for a source."""
        normalized_ts = normalize_utc(last_ingested_at) if last_ingested_at is not None else None
        sql = """
            INSERT INTO etl_watermark (
                source, last_run_id, last_ingested_at, updated_at
            ) VALUES (%s, %s, %s, NOW())
            ON CONFLICT (source) DO UPDATE SET
                last_run_id = COALESCE(EXCLUDED.last_run_id, etl_watermark.last_run_id),
                last_ingested_at = GREATEST(etl_watermark.last_ingested_at, EXCLUDED.last_ingested_at),
                updated_at = NOW()
        """
        try:
            with self._conn.cursor() as cur:
                cur.execute(sql, (source, last_run_id, normalized_ts))
            if commit:
                self._conn.commit()
        except Exception:
            if commit:
                self._conn.rollback()
            raise

    def upsert_dim_time(
        self,
        dim_time_rows: Sequence[DimTimeRow],
        commit: bool = True,
    ) -> int:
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
                row.time_key,
                row.full_timestamp_utc,
                row.date,
                row.year,
                row.month,
                row.day,
                row.hour,
                row.day_of_week,
                row.is_daytime,
            )
            for row in dim_time_rows
        ]
        return self._execute_upsert(sql, values, commit=commit)

    def upsert_dq_audit_summary(
        self,
        audit_rows: Sequence[DqAuditRow],
        commit: bool = True,
    ) -> int:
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
        return self._execute_upsert(sql, values, commit=commit)

    def upsert_fact_zone_hourly(
        self,
        facts: Sequence[HourlyZoneFact],
        zone_keys: Dict[str, int],
        commit: bool = True,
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
        dropped = len(facts) - len(values)
        if dropped > 0:
            logger.warning(
                "upsert_fact_zone_hourly dropped_unmapped_rows=%d (missing zone_key)",
                dropped,
            )
        return self._execute_upsert(
            sql,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
            commit=commit,
        )

    def upsert_fact_alerts(
        self,
        alerts: Sequence[AlertEvent],
        dim_keys: DimensionKeys,
        commit: bool = True,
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
                observed_value = CASE
                    WHEN fact_alert.severity = 'high' AND EXCLUDED.severity <> 'high'
                    THEN fact_alert.observed_value
                    ELSE EXCLUDED.observed_value
                END,
                threshold_min = EXCLUDED.threshold_min,
                threshold_max = EXCLUDED.threshold_max,
                severity = CASE
                    WHEN fact_alert.severity = 'high' OR EXCLUDED.severity = 'high'
                    THEN 'high'
                    ELSE EXCLUDED.severity
                END,
                triggered_at = CASE
                    WHEN fact_alert.severity = 'high' AND EXCLUDED.severity <> 'high'
                    THEN fact_alert.triggered_at
                    ELSE EXCLUDED.triggered_at
                END
        """
        values = [
            (
                a.alert_id,
                time_key_from_utc(a.triggered_at),
                dim_keys.zones[a.zone_id],
                dim_keys.crops[a.crop_code],
                dim_keys.devices[a.device_id],
                a.metric_name,
                a.observed_value,
                a.threshold_min,
                a.threshold_max,
                a.severity,
                normalize_utc(a.triggered_at),
            )
            for a in alerts
            if (
                a.zone_id in dim_keys.zones
                and a.crop_code in dim_keys.crops
                and a.device_id in dim_keys.devices
            )
        ]
        dropped = len(alerts) - len(values)
        if dropped > 0:
            logger.warning(
                "upsert_fact_alerts dropped_unmapped_rows=%d (missing dimension key)",
                dropped,
            )
        return self._execute_upsert(sql, values, commit=commit)

    def upsert_fact_recommendations(
        self,
        recommendations: Sequence[DosingRecommendation],
        dim_keys: DimensionKeys,
        zone_to_crop_code: Dict[str, str],
        commit: bool = True,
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
                r.zone_id not in dim_keys.zones
                or crop_code is None
                or crop_code not in dim_keys.crops
                or r.pump_device_id not in dim_keys.devices
            ):
                continue
            values.append(
                (
                    r.rec_id,
                    time_key_from_utc(r.created_at),
                    dim_keys.zones[r.zone_id],
                    dim_keys.crops[crop_code],
                    dim_keys.devices[r.pump_device_id],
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
        dropped = len(recommendations) - len(values)
        if dropped > 0:
            logger.warning(
                "upsert_fact_recommendations dropped_unmapped_rows=%d (missing dimension key)",
                dropped,
            )
        return self._execute_upsert(sql, values, commit=commit)

    def load_star_schema_bundle(
        self,
        bundle: StarSchemaBundle,
        catalog: MasterCatalog,
        dim_keys: DimensionKeys,
        audit_rows: Optional[Sequence[DqAuditRow]] = None,
    ) -> Dict[str, int]:
        """Load dim_time, all Star Schema fact tables, and optional DQ audit rows atomically."""
        try:
            dim_time_count = self.upsert_dim_time(bundle.dim_time_rows, commit=False)
            hourly_count = self.upsert_fact_zone_hourly(
                bundle.hourly_facts,
                dim_keys.zones,
                commit=False,
            )
            alert_count = self.upsert_fact_alerts(
                bundle.alerts,
                dim_keys=dim_keys,
                commit=False,
            )
            rec_count = self.upsert_fact_recommendations(
                bundle.recommendations,
                dim_keys=dim_keys,
                zone_to_crop_code=catalog.zone_to_crop_code(),
                commit=False,
            )
            if audit_rows is not None:
                self.upsert_dq_audit_summary(audit_rows, commit=False)
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return {
            "dim_time": dim_time_count,
            "fact_zone_hourly": hourly_count,
            "fact_alert": alert_count,
            "fact_recommendation": rec_count,
        }
