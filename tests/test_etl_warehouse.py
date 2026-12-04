from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
import sys
from typing import Any

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def _reading(
    device_id: str,
    device_type: str,
    zone_id: str,
    ts: Any,
    data: dict[str, Any],
    source: str = "backfill",
) -> dict[str, Any]:
    return {
        "device_id": device_id,
        "device_type": device_type,
        "zone_id": zone_id,
        "timestamp": ts,
        "data": data,
        "source": source,
    }


def test_clean_raw_readings_handles_all_four_dirty_types_and_isolates_sources() -> None:
    from src.etl.cleaning import clean_raw_readings, reconcile_dq_audit

    base_hour = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)
    wib_ts = (base_hour + timedelta(minutes=1)).astimezone(timezone(timedelta(hours=7))).isoformat()
    epoch_s = int((base_hour + timedelta(minutes=2)).timestamp())
    epoch_ms = int((base_hour + timedelta(minutes=3)).timestamp() * 1000)

    backfill_docs = [
        # 3 clean nutrient rows in (BED-01, hour 10) establishing exact medians:
        # ph: [5.8, 6.0, 6.4] -> median 6.0; ec_ms_cm: [1.4, 1.5, 1.7] -> median 1.5; water_temp_c: [20.0, 21.0, 22.0] -> median 21.0
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:00:00Z", {"ph": 5.8, "ec_ms_cm": 1.4, "water_temp_c": 20.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", wib_ts, {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", epoch_s, {"ph": 6.4, "ec_ms_cm": 1.7, "water_temp_c": 22.0}),
        # Duplicate of epoch_s reading (same device_id, normalized_ts_utc, device_type) -> dropped
        _reading("BED-01-NUT-1", "nutrient", "BED-01", epoch_s, {"ph": 6.4, "ec_ms_cm": 1.7, "water_temp_c": 22.0}),
        # Out-of-range reading (ph=15.2) -> quarantined, must NOT affect median or clean rows
        _reading("BED-01-NUT-2", "nutrient", "BED-01", epoch_ms, {"ph": 15.2, "ec_ms_cm": 1.6, "water_temp_c": 21.0}),
        # Partial null reading (ph is None) -> imputed with (BED-01, hour 10) median 6.0
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:04:00Z", {"ph": None, "ec_ms_cm": 1.55, "water_temp_c": 21.5}),
        # All-null reading -> quarantined
        _reading("BED-01-NUT-2", "nutrient", "BED-01", "2026-11-20T10:05:00Z", {"ph": None, "ec_ms_cm": None, "water_temp_c": None}),
        # Climate reading in different hour (hour 11) + partial null in hour 11 -> uses hour 11 median (25.0), not hour 10
        _reading("BED-01-CLM-1", "climate", "BED-01", "2026-11-20T11:00:00Z", {"air_temp_c": 24.0, "humidity_pct": 60.0, "light_lux": 12000.0}),
        _reading("BED-01-CLM-2", "climate", "BED-01", "2026-11-20T11:01:00Z", {"air_temp_c": 26.0, "humidity_pct": 62.0, "light_lux": 14000.0}),
        _reading("BED-01-CLM-1", "climate", "BED-01", "2026-11-20T11:02:00Z", {"air_temp_c": None, "humidity_pct": 61.0, "light_lux": 13000.0}),
        # Pump reading with epoch_ms timestamp
        _reading("BED-01-PUMP-1", "pump", "BED-01", "2026-11-20T10:06:00Z", {"pump_on": True, "dose_ml": 12.5}),
    ]

    cleaned_df, detected, quarantined = clean_raw_readings(backfill_docs, source="backfill")

    # Expect: 11 raw - 1 duplicate - 1 out_of_range - 1 all_null = 8 clean rows
    assert len(cleaned_df) == 8
    assert quarantined == 2
    assert detected == {
        "inconsistent_timestamp": 4,  # wib_ts + epoch_s + duplicate epoch_s + epoch_ms
        "duplicate_message": 1,
        "out_of_range": 1,
        "null_value": 3,  # partial nutrient + all-null nutrient + partial climate
    }

    # Verify timestamps normalized to UTC ISO-8601
    assert all(ts.endswith("Z") for ts in cleaned_df["normalized_ts_iso"])
    assert pd.api.types.is_datetime64_any_dtype(cleaned_df["normalized_ts_utc"])

    # Verify partial null imputation used local (zone_id, hour) median
    imputed_nut = cleaned_df[
        (cleaned_df["device_id"] == "BED-01-NUT-1")
        & (cleaned_df["normalized_ts_iso"] == "2026-11-20T10:04:00Z")
    ].iloc[0]
    assert imputed_nut["ph"] == 6.0

    imputed_clm = cleaned_df[
        (cleaned_df["device_id"] == "BED-01-CLM-1")
        & (cleaned_df["normalized_ts_iso"] == "2026-11-20T11:02:00Z")
    ].iloc[0]
    assert imputed_clm["air_temp_c"] == 25.0

    # Verify out-of-range row was quarantined (not clipped)
    assert cleaned_df[cleaned_df["normalized_ts_iso"] == "2026-11-20T10:03:00Z"].empty

    # Verify DQ Audit reconciliation separates backfill vs live strictly
    manifest_docs = [
        {"run_id": "bf-run-1", "source": "backfill", "dirty_type": "inconsistent_timestamp", "zone_id": "BED-01", "injected_count": 4},
        {"run_id": "bf-run-1", "source": "backfill", "dirty_type": "duplicate_message", "zone_id": "BED-01", "injected_count": 1},
        {"run_id": "bf-run-1", "source": "backfill", "dirty_type": "out_of_range", "zone_id": "BED-01", "injected_count": 1},
        {"run_id": "bf-run-1", "source": "backfill", "dirty_type": "null_value", "zone_id": "BED-01", "injected_count": 3},
        # Live manifest entries that MUST NOT pollute backfill audit
        {"run_id": "live-run-99", "source": "live", "dirty_type": "null_value", "zone_id": "BED-01", "injected_count": 50},
    ]

    bf_audit = reconcile_dq_audit(manifest_docs, detected, source="backfill")
    assert len(bf_audit) == 4
    by_type = {row.dirty_type: row for row in bf_audit}
    assert by_type["inconsistent_timestamp"].run_id == "bf-run-1"
    assert by_type["inconsistent_timestamp"].injected_count == 4
    assert by_type["inconsistent_timestamp"].detected_count == 4
    assert by_type["inconsistent_timestamp"].detection_rate_pct == 100.0
    assert by_type["null_value"].injected_count == 3
    assert by_type["null_value"].detected_count == 3
    assert by_type["null_value"].detection_rate_pct == 100.0
    assert all(row.source == "backfill" for row in bf_audit)

    live_audit = reconcile_dq_audit(
        manifest_docs,
        {"inconsistent_timestamp": 0, "duplicate_message": 0, "out_of_range": 0, "null_value": 50},
        source="live",
    )
    live_by_type = {row.dirty_type: row for row in live_audit}
    assert live_by_type["null_value"].injected_count == 50
    assert live_by_type["null_value"].detected_count == 50
    assert live_by_type["inconsistent_timestamp"].injected_count == 0
    assert all(row.source == "live" for row in live_audit)


def _sample_catalog():
    from src.etl.models import MasterCatalog, MasterCrop, MasterDevice, MasterZone

    installed = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    crops = (
        MasterCrop("LETTUCE", "Selada (Lettuce)", 5.5, 6.5, 1.2, 1.8, 18.0, 24.0, 18.0, 26.0, 55.0, 75.0),
        MasterCrop("BOK_CHOY", "Pakcoy (Bok Choy)", 6.0, 7.0, 1.5, 2.2, 18.0, 25.0, 20.0, 28.0, 55.0, 80.0),
    )
    zones = (
        MasterZone("BED-01", "Hydroponic Bed 01 - Selada", "LETTUCE", 250.0),
        MasterZone("BED-02", "Hydroponic Bed 02 - Pakcoy", "BOK_CHOY", 250.0),
    )
    devices = (
        MasterDevice("BED-01-NUT-1", "nutrient", "BED-01", installed),
        MasterDevice("BED-01-CLM-1", "climate", "BED-01", installed),
        MasterDevice("BED-01-PUMP-1", "pump", "BED-01", installed),
        MasterDevice("BED-02-NUT-1", "nutrient", "BED-02", installed),
        MasterDevice("BED-02-CLM-1", "climate", "BED-02", installed),
        MasterDevice("BED-02-PUMP-1", "pump", "BED-02", installed),
    )
    return MasterCatalog(crops=crops, zones=zones, devices=devices)


def test_build_star_schema_bundle_reuses_shared_rules_cooldown_and_hourly_oor() -> None:
    from src.etl.cleaning import clean_raw_readings
    from src.etl.transform import build_star_schema_bundle

    catalog = _sample_catalog()
    raw_docs = [
        # BED-01 high pH across 20 minutes -> 5 out-of-range minutes, 2 ph_down recommendations (at :00 and :15 due to 15m Cooldown)
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:00:00Z", {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:05:00Z", {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:10:00Z", {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:15:00Z", {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:20:00Z", {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-CLM-1", "climate", "BED-01", "2026-11-20T10:00:00Z", {"air_temp_c": 22.0, "humidity_pct": 65.0, "light_lux": 20000.0}),
        # Two pump ticks in minute :01 (max dose_ml = 12.0) + one tick in :02 (8.0) -> 2 active minutes, 20.0 ml total
        _reading("BED-01-PUMP-1", "pump", "BED-01", "2026-11-20T10:01:00Z", {"pump_on": True, "dose_ml": 12.0}),
        _reading("BED-01-PUMP-1", "pump", "BED-01", "2026-11-20T10:01:30Z", {"pump_on": True, "dose_ml": 12.0}),
        _reading("BED-01-PUMP-1", "pump", "BED-01", "2026-11-20T10:02:00Z", {"pump_on": True, "dose_ml": 8.0}),
        # BED-02 healthy
        _reading("BED-02-NUT-1", "nutrient", "BED-02", "2026-11-20T10:00:00Z", {"ph": 6.5, "ec_ms_cm": 1.8, "water_temp_c": 21.5}),
    ]
    cleaned_df, _, _ = clean_raw_readings(raw_docs, source="backfill")
    bundle = build_star_schema_bundle(cleaned_df, catalog, cooldown_minutes=15)

    assert len(bundle.dim_time_rows) == 1
    assert bundle.dim_time_rows[0].time_key == 2026112010
    assert bundle.dim_time_rows[0].is_daytime is True

    # Shared evaluator emits 2 ph_down recommendations respecting 15m Cooldown
    assert len(bundle.recommendations) == 2
    assert [r.recommendation_type for r in bundle.recommendations] == ["ph_down", "ph_down"]
    assert bundle.recommendations[0].pump_device_id == "BED-01-PUMP-1"
    assert bundle.recommendations[0].cooldown_until == datetime(2026, 11, 20, 10, 15, 0, tzinfo=timezone.utc)
    assert bundle.recommendations[1].window_end == datetime(2026, 11, 20, 10, 15, 0, tzinfo=timezone.utc)

    # Shared Alert evaluator catches the 5 high-pH readings in BED-01 and none in BED-02
    assert len(bundle.alerts) == 5
    assert all(a.zone_id == "BED-01" and a.metric_name == "ph" for a in bundle.alerts)

    facts_by_zone = {f.zone_id: f for f in bundle.hourly_facts}
    bed1 = facts_by_zone["BED-01"]
    assert bed1.time_key == 2026112010
    assert bed1.avg_ph == 6.8
    assert bed1.out_of_range_minutes_ph == 5
    assert bed1.out_of_range_minutes_ec == 0
    assert bed1.pump_active_minutes == 2
    assert bed1.total_dose_ml == 20.0
    assert bed1.reading_count == 9

    bed2 = facts_by_zone["BED-02"]
    assert bed2.out_of_range_minutes_ph == 0
    assert bed2.out_of_range_minutes_ec == 0
    assert bed2.reading_count == 1


def _load_env() -> dict[str, str]:
    from src.etl.env import load_env_map

    return load_env_map(PROJECT_ROOT)


@pytest.mark.integration
def test_seam2_postgres_idempotency_audit_separation_and_kriteria3_queries() -> None:
    import uuid
    import psycopg2

    from src.etl.pipeline import run_etl_pipeline
    from src.etl.warehouse import (
        SQL_RECOMMENDATIONS_PER_ZONE_PER_DAY,
        SQL_ZONE_MOST_OUT_OF_RANGE,
        WarehouseLoader,
    )

    env_vals = _load_env()
    conn = psycopg2.connect(
        host="127.0.0.1",
        port=int(str(env_vals.get("WAREHOUSE_PORT", "5432"))),
        dbname=str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")),
        user=str(env_vals.get("WAREHOUSE_USER", "dw_user")),
        password=str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")),
    )
    schema_name = f"etl_test_{uuid.uuid4().hex[:10]}"
    schema_sql = (PROJECT_ROOT / "src" / "sql" / "postgres" / "warehouse_schema.sql").read_text(
        encoding="utf-8"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema_name}"')
            cur.execute(f'SET search_path TO "{schema_name}"')
            cur.execute(schema_sql)
        conn.commit()

        catalog = _sample_catalog()
        day1_wib = datetime(2026, 11, 20, 10, 1, 0, tzinfo=timezone.utc).astimezone(
            timezone(timedelta(hours=7))
        ).isoformat()
        day1_epoch_s = int(datetime(2026, 11, 20, 10, 2, 0, tzinfo=timezone.utc).timestamp())

        backfill_raw = [
            # BED-01: 1 out-of-range minute on Day 1 (ph=6.8), plus 1 duplicate, 1 out_of_range physical, 1 partial null
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:00:00Z", {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", day1_wib, {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", day1_epoch_s, {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:02:30Z", {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:02:30Z", {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:03:00Z", {"ph": 15.2, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:04:00Z", {"ph": None, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            # BED-02: 3 out-of-range minutes across Day 1 & Day 2 (triggers 1 ph_down per day -> 2 total)
            _reading("BED-02-NUT-1", "nutrient", "BED-02", "2026-11-20T10:00:00Z", {"ph": 7.4, "ec_ms_cm": 1.8, "water_temp_c": 22.0}),
            _reading("BED-02-NUT-1", "nutrient", "BED-02", "2026-11-20T10:01:00Z", {"ph": 7.4, "ec_ms_cm": 1.8, "water_temp_c": 22.0}),
            _reading("BED-02-NUT-1", "nutrient", "BED-02", "2026-11-21T11:00:00Z", {"ph": 7.5, "ec_ms_cm": 1.8, "water_temp_c": 22.0}),
        ]
        live_raw = [
            _reading("BED-02-NUT-1", "nutrient", "BED-02", "2026-11-21T12:00:00Z", {"ph": -2.0, "ec_ms_cm": 1.8, "water_temp_c": 22.0}, source="live"),
            _reading("BED-02-NUT-1", "nutrient", "BED-02", "2026-11-21T12:01:00Z", {"ph": 6.5, "ec_ms_cm": 1.8, "water_temp_c": 22.0}, source="live"),
        ]
        manifest_docs = [
            {"run_id": "bf-seam2", "source": "backfill", "dirty_type": "inconsistent_timestamp", "zone_id": "BED-01", "injected_count": 2},
            {"run_id": "bf-seam2", "source": "backfill", "dirty_type": "duplicate_message", "zone_id": "BED-01", "injected_count": 1},
            {"run_id": "bf-seam2", "source": "backfill", "dirty_type": "out_of_range", "zone_id": "BED-01", "injected_count": 1},
            {"run_id": "bf-seam2", "source": "backfill", "dirty_type": "null_value", "zone_id": "BED-01", "injected_count": 1},
            {"run_id": "live-seam2", "source": "live", "dirty_type": "out_of_range", "zone_id": "BED-02", "injected_count": 1},
        ]

        loader = WarehouseLoader(conn=conn)
        raw_by_source = {"backfill": backfill_raw, "live": live_raw}
        manifest_by_source = {
            "backfill": [m for m in manifest_docs if m["source"] == "backfill"],
            "live": [m for m in manifest_docs if m["source"] == "live"],
        }

        run1 = run_etl_pipeline(raw_by_source, manifest_by_source, catalog, loader, cooldown_minutes=15)

        def _table_counts() -> dict[str, int]:
            tables = (
                "dim_crop",
                "dim_zone",
                "dim_device",
                "dim_time",
                "fact_zone_hourly",
                "fact_alert",
                "fact_recommendation",
                "dq_audit_summary",
            )
            counts: dict[str, int] = {}
            with conn.cursor() as cur:
                for tbl in tables:
                    cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                    counts[tbl] = int(cur.fetchone()[0])
            return counts

        counts_after_run1 = _table_counts()
        run2 = run_etl_pipeline(raw_by_source, manifest_by_source, catalog, loader, cooldown_minutes=15)
        counts_after_run2 = _table_counts()

        assert counts_after_run1 == counts_after_run2
        assert counts_after_run1["dim_crop"] == 2
        assert counts_after_run1["dim_zone"] == 2
        assert counts_after_run1["dim_device"] == 6
        assert counts_after_run1["dim_time"] == 3  # 2026-11-20T10, 2026-11-21T11, 2026-11-21T12
        assert counts_after_run1["fact_zone_hourly"] == 4
        assert counts_after_run1["fact_alert"] == 4
        assert counts_after_run1["fact_recommendation"] == 3  # BED-01 day1, BED-02 day1, BED-02 day2
        assert counts_after_run1["dq_audit_summary"] == 8  # 4 backfill + 4 live
        assert run1.fact_counts == run2.fact_counts

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT source, dirty_type, injected_count, detected_count, detection_rate_pct
                FROM dq_audit_summary
                ORDER BY source, dirty_type
                """
            )
            audit_rows = {(r[0], r[1]): (r[2], r[3], float(r[4])) for r in cur.fetchall()}

            assert audit_rows[("backfill", "inconsistent_timestamp")] == (2, 2, 100.0)
            assert audit_rows[("backfill", "duplicate_message")] == (1, 1, 100.0)
            assert audit_rows[("backfill", "out_of_range")] == (1, 1, 100.0)
            assert audit_rows[("backfill", "null_value")] == (1, 1, 100.0)
            assert audit_rows[("live", "out_of_range")] == (1, 1, 100.0)
            assert audit_rows[("live", "null_value")] == (0, 0, 0.0)

            cur.execute(SQL_ZONE_MOST_OUT_OF_RANGE)
            oor_ranking = cur.fetchall()
            assert oor_ranking[0][0] == "BED-02"
            assert int(oor_ranking[0][5]) == 3  # total_oor_minutes
            assert int(oor_ranking[0][6]) == 3  # total_alerts
            assert oor_ranking[1][0] == "BED-01"
            assert int(oor_ranking[1][5]) == 1

            cur.execute(SQL_RECOMMENDATIONS_PER_ZONE_PER_DAY)
            rec_daily = [(str(r[0]), r[1], int(r[3])) for r in cur.fetchall()]
            assert rec_daily == [
                ("2026-11-20", "BED-01", 1),
                ("2026-11-20", "BED-02", 1),
                ("2026-11-21", "BED-02", 1),
            ]
    finally:
        conn.rollback()
        try:
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            conn.commit()
        finally:
            conn.close()


@pytest.mark.integration
def test_warehouse_loader_load_star_schema_bundle_rolls_back_atomically_on_partial_failure(
    monkeypatch,
) -> None:
    import uuid
    import psycopg2
    import pytest

    from src.etl.cleaning import clean_raw_readings
    from src.etl.transform import build_star_schema_bundle
    from src.etl.warehouse import WarehouseLoader

    env_vals = _load_env()
    conn = psycopg2.connect(
        host="127.0.0.1",
        port=int(str(env_vals.get("WAREHOUSE_PORT", "5432"))),
        dbname=str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")),
        user=str(env_vals.get("WAREHOUSE_USER", "dw_user")),
        password=str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")),
    )
    schema_name = f"etl_atomic_{uuid.uuid4().hex[:10]}"
    schema_sql = (PROJECT_ROOT / "src" / "sql" / "postgres" / "warehouse_schema.sql").read_text(
        encoding="utf-8"
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema_name}"')
            cur.execute(f'SET search_path TO "{schema_name}"')
            cur.execute(schema_sql)
        conn.commit()

        catalog = _sample_catalog()
        raw_docs = [
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:00:00Z", {"ph": 6.9, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
            _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:05:00Z", {"ph": 6.9, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        ]
        cleaned_df, _, _ = clean_raw_readings(raw_docs, source="backfill")
        bundle = build_star_schema_bundle(cleaned_df, catalog, cooldown_minutes=15)

        loader = WarehouseLoader(conn=conn)
        dim_keys = loader.sync_master_dimensions(catalog)

        def _count_bundle_tables() -> dict[str, int]:
            tables = ("dim_time", "fact_zone_hourly", "fact_alert", "fact_recommendation")
            counts: dict[str, int] = {}
            with conn.cursor() as cur:
                for tbl in tables:
                    cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                    counts[tbl] = int(cur.fetchone()[0])
            return counts

        with monkeypatch.context() as mp:
            def _fail_recommendations(*_args, **_kwargs):
                raise RuntimeError("mid-bundle failure")

            mp.setattr(loader, "upsert_fact_recommendations", _fail_recommendations)
            with pytest.raises(RuntimeError, match="mid-bundle failure"):
                loader.load_star_schema_bundle(bundle, catalog=catalog, dim_keys=dim_keys)

        assert _count_bundle_tables() == {
            "dim_time": 0,
            "fact_zone_hourly": 0,
            "fact_alert": 0,
            "fact_recommendation": 0,
        }

        loaded = loader.load_star_schema_bundle(bundle, catalog=catalog, dim_keys=dim_keys)
        assert loaded == {
            "dim_time": 1,
            "fact_zone_hourly": 1,
            "fact_alert": 2,
            "fact_recommendation": 1,
        }
        assert _count_bundle_tables() == loaded
    finally:
        conn.rollback()
        try:
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            conn.commit()
        finally:
            conn.close()


def test_etl_runner_loads_dotenv_before_env_example_without_overriding_shell_env(
    tmp_path,
    monkeypatch,
) -> None:
    import os
    from src.etl.runner import _load_local_env_defaults

    (tmp_path / ".env.example").write_text(
        "TEST_PID_SHELL=from_example\n"
        "TEST_PID_DOTENV=from_example\n"
        "TEST_PID_EXAMPLE_ONLY=only_in_example\n",
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        "TEST_PID_SHELL=from_dotenv\n"
        "TEST_PID_DOTENV=from_dotenv\n",
        encoding="utf-8",
    )

    monkeypatch.setenv("TEST_PID_SHELL", "from_shell")
    monkeypatch.delenv("TEST_PID_DOTENV", raising=False)
    monkeypatch.delenv("TEST_PID_EXAMPLE_ONLY", raising=False)

    _load_local_env_defaults(project_root=tmp_path)

    assert os.environ["TEST_PID_SHELL"] == "from_shell"
    assert os.environ["TEST_PID_DOTENV"] == "from_dotenv"
    assert os.environ["TEST_PID_EXAMPLE_ONLY"] == "only_in_example"


def test_load_env_map_precedence(tmp_path, monkeypatch) -> None:
    from src.etl.env import load_env_map

    (tmp_path / ".env.example").write_text(
        "VAR_SHELL=example\nVAR_DOTENV=example\nVAR_EXAMPLE=example\n",
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        "VAR_SHELL=dotenv\nVAR_DOTENV=dotenv\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("VAR_SHELL", "shell")
    monkeypatch.delenv("VAR_DOTENV", raising=False)
    monkeypatch.delenv("VAR_EXAMPLE", raising=False)

    env_map = load_env_map(tmp_path)
    assert env_map["VAR_SHELL"] == "shell"
    assert env_map["VAR_DOTENV"] == "dotenv"
    assert env_map["VAR_EXAMPLE"] == "example"


class _FakeWarehouseCursor:
    def __init__(self) -> None:
        self._last_sql = ""

    def __enter__(self) -> "_FakeWarehouseCursor":
        return self

    def __exit__(self, *_args: Any) -> None:
        return None

    def execute(self, sql: str) -> None:
        self._last_sql = sql

    def fetchall(self) -> list[tuple[str, int]]:
        if "FROM dim_crop" in self._last_sql:
            return [("LETTUCE", 1), ("BOK_CHOY", 2)]
        if "FROM dim_zone" in self._last_sql:
            return [("BED-01", 10), ("BED-02", 20)]
        if "FROM dim_device" in self._last_sql:
            return [("BED-01-NUT-1", 100), ("BED-02-NUT-1", 200)]
        return []


class _FakeWarehouseConn:
    def __init__(self) -> None:
        self.commits = 0
        self.rollbacks = 0
        self.closed = 0

    def cursor(self) -> _FakeWarehouseCursor:
        return _FakeWarehouseCursor()

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = 1


def test_sync_master_dimensions_commits_once_rolls_back_and_logs_dropped_zones(
    monkeypatch,
    caplog,
) -> None:
    from src.etl.models import MasterCatalog, MasterZone
    from src.etl.warehouse import WarehouseLoader

    base_catalog = _sample_catalog()
    catalog_with_unmapped = MasterCatalog(
        crops=base_catalog.crops,
        zones=base_catalog.zones + (MasterZone("BED-99", "Unknown Bed", "UNKNOWN_CROP", 100.0),),
        devices=base_catalog.devices,
    )

    executed: list[tuple[str, list[Any]]] = []

    def _ok_execute_values(_cur, sql, values, template=None, page_size=None) -> None:
        executed.append((sql, list(values)))

    monkeypatch.setattr("src.etl.warehouse.execute_values", _ok_execute_values)
    conn = _FakeWarehouseConn()
    loader = WarehouseLoader(conn=conn)

    with caplog.at_level(logging.WARNING, logger="src.etl.warehouse"):
        dim_keys = loader.sync_master_dimensions(catalog_with_unmapped)

    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert len(executed) == 3
    assert dim_keys.crops == {"LETTUCE": 1, "BOK_CHOY": 2}
    assert any(
        "sync_master_dimensions dropped_unmapped_rows=1" in rec.message
        for rec in caplog.records
    )

    def _fail_on_device(_cur, sql, values, template=None, page_size=None) -> None:
        if "INSERT INTO dim_device" in sql:
            raise RuntimeError("device upsert failed")

    monkeypatch.setattr("src.etl.warehouse.execute_values", _fail_on_device)
    failing_conn = _FakeWarehouseConn()
    failing_loader = WarehouseLoader(conn=failing_conn)
    with pytest.raises(RuntimeError, match="device upsert failed"):
        failing_loader.sync_master_dimensions(catalog_with_unmapped)

    assert failing_conn.commits == 0
    assert failing_conn.rollbacks == 1


def test_load_star_schema_bundle_commits_or_rolls_back_with_dq_audit_and_logs_drops(
    monkeypatch,
    caplog,
) -> None:
    from src.etl.models import (
        DimTimeRow,
        DimensionKeys,
        DqAuditRow,
        HourlyZoneFact,
        StarSchemaBundle,
    )
    from src.etl.warehouse import WarehouseLoader
    from src.spark.dosing_rules import DosingRecommendation
    from src.spark.processor import AlertEvent

    ts = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)
    catalog = _sample_catalog()
    dim_keys = DimensionKeys(
        crops={"LETTUCE": 1, "BOK_CHOY": 2},
        zones={"BED-01": 10},
        devices={"BED-01-PUMP-1": 101},
    )
    bundle = StarSchemaBundle(
        dim_time_rows=[
            DimTimeRow(
                time_key=2026112010,
                full_timestamp_utc=ts,
                date=ts.date(),
                year=2026,
                month=11,
                day=20,
                hour=10,
                day_of_week=4,
                is_daytime=True,
            )
        ],
        hourly_facts=[
            HourlyZoneFact("BED-99", 2026112010, 6.0, 5.9, 6.1, 1.5, 21.0, 23.0, 65.0, 12000.0, 0.0, 0, 0, 0, 1),
        ],
        alerts=[
            AlertEvent(
                alert_id="BED-99-NUT-1:ph:202611201000",
                zone_id="BED-99",
                device_id="BED-99-NUT-1",
                crop_code="LETTUCE",
                metric_name="ph",
                observed_value=7.5,
                threshold_min=5.5,
                threshold_max=6.5,
                severity="high",
                triggered_at=ts,
            )
        ],
        recommendations=[
            DosingRecommendation(
                rec_id="REC-BED-99-202611201000",
                zone_id="BED-99",
                pump_device_id="BED-99-PUMP-1",
                recommendation_type="ph_down",
                trigger_metric="ph",
                trigger_avg_value=7.2,
                threshold_min=5.5,
                threshold_max=6.5,
                sample_count=5,
                window_start=ts - timedelta(minutes=10),
                window_end=ts,
                recommended_dose_ml=20.0,
                cooldown_until=ts + timedelta(minutes=15),
                created_at=ts,
            )
        ],
    )
    audit_rows = [
        DqAuditRow(
            run_id="run-1",
            source="backfill",
            dirty_type="out_of_range",
            injected_count=1,
            detected_count=1,
            remediation_strategy="quarantine_from_analytics",
            detection_rate_pct=100.0,
            audited_at=ts,
        )
    ]

    executed_sqls: list[str] = []

    def _ok_execute_values(_cur, sql, values, template=None, page_size=None) -> None:
        executed_sqls.append(sql)

    monkeypatch.setattr("src.etl.warehouse.execute_values", _ok_execute_values)
    conn = _FakeWarehouseConn()
    loader = WarehouseLoader(conn=conn)

    with caplog.at_level(logging.WARNING, logger="src.etl.warehouse"):
        counts = loader.load_star_schema_bundle(
            bundle,
            catalog=catalog,
            dim_keys=dim_keys,
            audit_rows=audit_rows,
        )

    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert counts == {
        "dim_time": 1,
        "fact_zone_hourly": 0,
        "fact_alert": 0,
        "fact_recommendation": 0,
    }
    assert any("INSERT INTO dq_audit_summary" in sql for sql in executed_sqls)
    messages = [rec.message for rec in caplog.records]
    assert any("upsert_fact_zone_hourly dropped_unmapped_rows=1" in msg for msg in messages)
    assert any("upsert_fact_alerts dropped_unmapped_rows=1" in msg for msg in messages)
    assert any("upsert_fact_recommendations dropped_unmapped_rows=1" in msg for msg in messages)

    def _fail_on_audit(_cur, sql, values, template=None, page_size=None) -> None:
        if "INSERT INTO dq_audit_summary" in sql:
            raise RuntimeError("audit failure")

    monkeypatch.setattr("src.etl.warehouse.execute_values", _fail_on_audit)
    failing_conn = _FakeWarehouseConn()
    failing_loader = WarehouseLoader(conn=failing_conn)
    with pytest.raises(RuntimeError, match="audit failure"):
        failing_loader.load_star_schema_bundle(
            bundle,
            catalog=catalog,
            dim_keys=dim_keys,
            audit_rows=audit_rows,
        )

    assert failing_conn.commits == 0
    assert failing_conn.rollbacks == 1


def test_sweep_stale_staging_files_removes_only_expired_pickles(tmp_path) -> None:
    import os
    import time
    from src.etl.pipeline import _sweep_stale_staging_files

    stale = tmp_path / "stale_cleaned.pkl"
    fresh = tmp_path / "fresh_cleaned.pkl"
    other = tmp_path / "keep.txt"
    for p in (stale, fresh, other):
        p.write_bytes(b"data")

    old_mtime = time.time() - (30 * 3600)
    os.utime(stale, (old_mtime, old_mtime))

    removed = _sweep_stale_staging_files(tmp_path, max_age_hours=24.0)
    assert removed == 1
    assert not stale.exists()
    assert fresh.exists()
    assert other.exists()


def test_fetch_dimension_keys_and_prune_realtime_tables_commit_and_rollback() -> None:
    from src.etl.warehouse import WarehouseLoader

    class _PruneCursor:
        def __init__(self, conn: "_PruneConn") -> None:
            self._conn = conn
            self._last_sql = ""
            self.rowcount = 0

        def __enter__(self) -> "_PruneCursor":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def execute(self, sql: str, params=None) -> None:
            self._last_sql = sql
            self._conn.executed.append((sql, params))
            if self._conn.fail_on and self._conn.fail_on in sql:
                raise RuntimeError("prune error")
            if sql.startswith("DELETE FROM "):
                self.rowcount = 2

        def fetchall(self) -> list[tuple[str, int]]:
            if "FROM dim_crop" in self._last_sql:
                return [("LETTUCE", 1)]
            if "FROM dim_zone" in self._last_sql:
                return [("BED-01", 10)]
            if "FROM dim_device" in self._last_sql:
                return [("BED-01-NUT-1", 100)]
            return []

    class _PruneConn:
        def __init__(self, fail_on: str | None = None) -> None:
            self.commits = 0
            self.rollbacks = 0
            self.closed = 0
            self.fail_on = fail_on
            self.executed: list[tuple[str, Any]] = []

        def cursor(self) -> _PruneCursor:
            return _PruneCursor(self)

        def commit(self) -> None:
            self.commits += 1

        def rollback(self) -> None:
            self.rollbacks += 1

        def close(self) -> None:
            self.closed = 1

    ok_conn = _PruneConn()
    loader = WarehouseLoader(conn=ok_conn)
    dim_keys = loader.fetch_dimension_keys()
    assert dim_keys.crops == {"LETTUCE": 1}
    assert dim_keys.zones == {"BED-01": 10}
    assert dim_keys.devices == {"BED-01-NUT-1": 100}

    deleted = loader.prune_realtime_tables(retention_hours=48)
    assert deleted == {
        "rt_zone_aggregates": 2,
        "rt_alerts": 2,
        "rt_out_of_range_minutes": 2,
        "rt_recommendations": 2,
    }
    assert ok_conn.commits == 1
    assert ok_conn.rollbacks == 0

    bad_conn = _PruneConn(fail_on="rt_out_of_range_minutes")
    bad_loader = WarehouseLoader(conn=bad_conn)
    with pytest.raises(RuntimeError, match="prune error"):
        bad_loader.prune_realtime_tables(retention_hours=48)
    assert bad_conn.commits == 0
    assert bad_conn.rollbacks == 1


def test_etl_watermark_get_and_upsert_commit_rollback() -> None:
    from src.etl.warehouse import WarehouseLoader

    ts = datetime(2026, 11, 24, 10, 15, 0, tzinfo=timezone(timedelta(hours=7)))

    class _WatermarkCursor:
        def __init__(self, conn: "_WatermarkConn") -> None:
            self._conn = conn
            self._last_sql = ""
            self._last_params: Any = None

        def __enter__(self) -> "_WatermarkCursor":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def execute(self, sql: str, params=None) -> None:
            self._last_sql = sql
            self._last_params = params
            if self._conn.fail_upsert and "INSERT INTO etl_watermark" in sql:
                raise RuntimeError("watermark write failure")
            if "INSERT INTO etl_watermark" in sql and params is not None:
                src, run_id, ingested_at = params
                self._conn.stored[src] = (run_id, ingested_at)

        def fetchone(self):
            if "FROM etl_watermark" in self._last_sql:
                src = self._last_params[0]
                return self._conn.stored.get(src)
            return None

    class _WatermarkConn:
        def __init__(self, fail_upsert: bool = False) -> None:
            self.stored: dict[str, tuple[Any, Any]] = {}
            self.commits = 0
            self.rollbacks = 0
            self.closed = 0
            self.fail_upsert = fail_upsert

        def cursor(self) -> _WatermarkCursor:
            return _WatermarkCursor(self)

        def commit(self) -> None:
            self.commits += 1

        def rollback(self) -> None:
            self.rollbacks += 1

        def close(self) -> None:
            self.closed = 1

    ok_conn = _WatermarkConn()
    loader = WarehouseLoader(conn=ok_conn)
    assert loader.get_etl_watermark("live") is None

    loader.upsert_etl_watermark("live", last_run_id=None, last_ingested_at=ts)
    assert ok_conn.commits == 1
    assert ok_conn.rollbacks == 0
    wm = loader.get_etl_watermark("live")
    assert wm == (None, ts.astimezone(timezone.utc))

    bad_conn = _WatermarkConn(fail_upsert=True)
    bad_loader = WarehouseLoader(conn=bad_conn)
    with pytest.raises(RuntimeError, match="watermark write failure"):
        bad_loader.upsert_etl_watermark("backfill", last_run_id="bf-1", last_ingested_at=None)
    assert bad_conn.commits == 0
    assert bad_conn.rollbacks == 1


def test_extract_mongo_raw_by_source_skips_backfill_and_queries_live_hour_aligned(
    monkeypatch,
) -> None:
    from src.etl.sources import extract_mongo_raw_by_source

    recorded_queries: list[tuple[str, dict[str, Any]]] = []

    class _FakeCursor(list):
        def batch_size(self, _n: int):
            return self

    class _FakeReadingsColl:
        def find(self, query: dict[str, Any], _projection: dict[str, int]):
            recorded_queries.append(("readings", query))
            return _FakeCursor([{"device_id": "BED-01-NUT-1", "source": "live"}])

    class _FakeManifestColl:
        def distinct(self, field: str, filt: dict[str, Any]):
            assert field == "run_id"
            assert filt == {"source": "backfill"}
            return ["bf-run-1"]

        def find(self, query: dict[str, Any], _projection: dict[str, int]):
            recorded_queries.append(("manifest", query))
            return _FakeCursor([{"run_id": "live-1", "source": "live"}])

    class _FakeClient:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    fake_client = _FakeClient()
    fake_db = {
        "sensor_readings": _FakeReadingsColl(),
        "dirty_injection_manifest": _FakeManifestColl(),
    }
    monkeypatch.setattr("src.etl.sources.connect_mongo_from_env", lambda: (fake_client, fake_db))

    wm_live_ts = datetime(2026, 11, 24, 10, 10, 0, tzinfo=timezone.utc)
    raw_by_source, manifest_by_source = extract_mongo_raw_by_source(
        sources=("backfill", "live"),
        watermarks={"backfill": ("bf-run-1", None), "live": (None, wm_live_ts)},
        overlap_minutes=15,
    )

    assert fake_client.closed is True
    assert raw_by_source["backfill"] == []
    assert manifest_by_source["backfill"] == []
    assert len(raw_by_source["live"]) == 1
    assert len(manifest_by_source["live"]) == 1

    # 10:10 - 15m = 09:55 -> floored to UTC hour boundary 09:00:00
    expected_since = datetime(2026, 11, 24, 9, 0, 0, tzinfo=timezone.utc)
    assert recorded_queries == [
        ("readings", {"source": "live", "ingested_at": {"$gte": expected_since}}),
        ("manifest", {"source": "live", "window_start": {"$gte": expected_since}}),
    ]


def test_reconcile_run_id_override_monotonic_watermark_fact_alert_and_min_samples() -> None:
    from src.etl.cleaning import clean_raw_readings, reconcile_dq_audit
    from src.etl.models import DimensionKeys
    from src.etl.transform import build_star_schema_bundle
    from src.etl.warehouse import WarehouseLoader
    from src.spark.processor import AlertEvent

    # 1) run_id_override prevents incremental live runs from overwriting "live-cumulative"
    rows = reconcile_dq_audit(
        [{"run_id": "live-1", "source": "live", "dirty_type": "out_of_range", "injected_count": 2}],
        {"out_of_range": 2},
        source="live",
        run_id_override="live-run-2",
    )
    assert all(r.run_id == "live-run-2" for r in rows)

    # 2) WarehouseLoader watermark SQL uses GREATEST, get_etl_watermark rolls back safely, fact_alert protects high
    executed: list[str] = []

    class _CheckCursor:
        def __init__(self, conn: "_CheckConn") -> None:
            self._conn = conn

        def __enter__(self) -> "_CheckCursor":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def execute(self, sql: str, params=None) -> None:
            executed.append(sql)
            if self._conn.raise_on_select and "FROM etl_watermark" in sql:
                raise RuntimeError("missing table")

        def fetchone(self):
            return None

    class _CheckConn:
        def __init__(self, raise_on_select: bool = False) -> None:
            self.raise_on_select = raise_on_select
            self.rollbacks = 0
            self.commits = 0
            self.closed = 0

        def cursor(self) -> _CheckCursor:
            return _CheckCursor(self)

        def commit(self) -> None:
            self.commits += 1

        def rollback(self) -> None:
            self.rollbacks += 1

        def close(self) -> None:
            self.closed = 1

    err_conn = _CheckConn(raise_on_select=True)
    err_loader = WarehouseLoader(conn=err_conn)
    assert err_loader.get_etl_watermark("live") is None
    assert err_conn.rollbacks == 1

    ok_conn = _CheckConn()
    ok_loader = WarehouseLoader(conn=ok_conn)
    ok_loader.upsert_etl_watermark("live", None, datetime(2026, 11, 24, 10, 0, tzinfo=timezone.utc))
    assert any("GREATEST(etl_watermark.last_ingested_at, EXCLUDED.last_ingested_at)" in sql for sql in executed)

    captured_alert_sql: list[str] = []
    ok_loader._execute_upsert = lambda sql, values, template=None, commit=True: captured_alert_sql.append(sql) or len(values)  # type: ignore[method-assign]
    ok_loader.upsert_fact_alerts(
        [
            AlertEvent(
                alert_id="BED-01-NUT-1:ph:202611241000",
                zone_id="BED-01",
                device_id="BED-01-NUT-1",
                crop_code="LETTUCE",
                metric_name="ph",
                observed_value=7.5,
                threshold_min=5.5,
                threshold_max=6.5,
                severity="high",
                triggered_at=datetime(2026, 11, 24, 10, 0, tzinfo=timezone.utc),
            )
        ],
        dim_keys=DimensionKeys(crops={"LETTUCE": 1}, zones={"BED-01": 10}, devices={"BED-01-NUT-1": 100}),
    )
    assert "WHEN fact_alert.severity = 'high' OR EXCLUDED.severity = 'high'" in captured_alert_sql[0]

    # 3) build_star_schema_bundle forwards min_samples consistently with Spark
    catalog = _sample_catalog()
    sparse_raw = [
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:00:00Z", {"ph": 7.1, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
        _reading("BED-01-NUT-1", "nutrient", "BED-01", "2026-11-20T10:01:00Z", {"ph": 7.1, "ec_ms_cm": 1.5, "water_temp_c": 21.0}),
    ]
    cleaned_df, _, _ = clean_raw_readings(sparse_raw, source="live")
    bundle_sparse = build_star_schema_bundle(cleaned_df, catalog, cooldown_minutes=15, min_samples=3)
    assert bundle_sparse.recommendations == []
    bundle_min1 = build_star_schema_bundle(cleaned_df, catalog, cooldown_minutes=15, min_samples=1)
    assert len(bundle_min1.recommendations) == 1



