from datetime import datetime, timezone
from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def test_parse_timestamp_to_utc_normalizes_all_four_formats() -> None:
    from src.spark.processor import parse_timestamp_to_utc

    expected = datetime(2026, 11, 24, 8, 0, 0, tzinfo=timezone.utc)

    ts_iso, inconsistent_iso = parse_timestamp_to_utc("2026-11-24T08:00:00Z")
    assert ts_iso == expected and inconsistent_iso is False

    ts_sec, inconsistent_sec = parse_timestamp_to_utc(int(expected.timestamp()))
    assert ts_sec == expected and inconsistent_sec is True

    ts_ms, inconsistent_ms = parse_timestamp_to_utc(int(expected.timestamp() * 1000))
    assert ts_ms == expected and inconsistent_ms is True

    ts_wib, inconsistent_wib = parse_timestamp_to_utc("2026-11-24T15:00:00+07:00")
    assert ts_wib == expected and inconsistent_wib is True

    for bad_val in (None, True, False, "not-a-timestamp", ""):
        parsed, flag = parse_timestamp_to_utc(bad_val)
        assert parsed is None and flag is True


def test_sanitize_reading_inflight_filters_impossible_and_null_metrics_without_mutating() -> None:
    from src.spark.processor import sanitize_reading_inflight

    raw_partial = {
        "device_id": "BED-01-NUT-1",
        "device_type": "nutrient",
        "zone_id": "BED-01",
        "timestamp": "2026-11-24T15:00:00+07:00",
        "data": {"ph": 15.2, "ec_ms_cm": None, "water_temp_c": 22.0},
    }
    raw_copy = {**raw_partial, "data": dict(raw_partial["data"])}

    cleaned = sanitize_reading_inflight(raw_partial)
    assert cleaned is not None
    assert cleaned.event_time_utc == datetime(2026, 11, 24, 8, 0, 0, tzinfo=timezone.utc)
    assert cleaned.was_inconsistent_ts is True
    assert cleaned.metrics == {"water_temp_c": 22.0}
    assert raw_partial == raw_copy

    raw_all_bad = {
        "device_id": "BED-02-CLM-1",
        "device_type": "climate",
        "zone_id": "BED-02",
        "timestamp": "2026-11-24T08:00:00Z",
        "data": {"air_temp_c": 88.0, "humidity_pct": 130.0, "light_lux": None},
    }
    assert sanitize_reading_inflight(raw_all_bad) is None


def test_evaluate_alerts_detects_nutrient_and_climate_breaches_and_reacts_to_threshold_updates() -> None:
    from src.spark.processor import CropThresholds, evaluate_alerts, sanitize_reading_inflight

    thresholds = {
        "BED-01": CropThresholds(
            zone_id="BED-01",
            crop_code="LETTUCE",
            ph_min=5.5,
            ph_max=6.5,
            ec_min=1.2,
            ec_max=1.8,
            water_temp_min=18.0,
            water_temp_max=24.0,
            air_temp_min=18.0,
            air_temp_max=26.0,
            humidity_min=55.0,
            humidity_max=75.0,
        )
    }

    nutrient_ok = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-1",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": "2026-11-24T08:05:10Z",
            "data": {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    nutrient_breach = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-2",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": "2026-11-24T08:05:10Z",
            "data": {"ph": 6.9, "ec_ms_cm": 1.5, "water_temp_c": 25.5},
        }
    )
    climate_breach = sanitize_reading_inflight(
        {
            "device_id": "BED-01-CLM-1",
            "device_type": "climate",
            "zone_id": "BED-01",
            "timestamp": "2026-11-24T08:05:12Z",
            "data": {"air_temp_c": 27.5, "humidity_pct": 48.0, "light_lux": 22000.0},
        }
    )
    assert nutrient_ok and nutrient_breach and climate_breach

    assert evaluate_alerts([nutrient_ok], thresholds) == []

    alerts = evaluate_alerts([nutrient_ok, nutrient_breach, climate_breach], thresholds)
    by_metric = {a.metric_name: a for a in alerts}
    assert set(by_metric.keys()) == {"ph", "water_temp_c", "air_temp_c", "humidity_pct"}
    assert by_metric["ph"].severity in {"medium", "high"}
    assert by_metric["air_temp_c"].observed_value == 27.5
    assert by_metric["humidity_pct"].threshold_min == 55.0

    # Re-evaluating the same minute yields deterministic alert_id for idempotent upsert.
    alerts_repeat = evaluate_alerts([nutrient_breach, climate_breach], thresholds)
    assert {a.alert_id for a in alerts_repeat} == {a.alert_id for a in alerts}

    # Widening thresholds dynamically suppresses previously breached metrics.
    relaxed = {
        "BED-01": CropThresholds(
            zone_id="BED-01",
            crop_code="LETTUCE",
            ph_min=5.5,
            ph_max=7.2,
            ec_min=1.2,
            ec_max=1.8,
            water_temp_min=18.0,
            water_temp_max=27.0,
            air_temp_min=18.0,
            air_temp_max=29.0,
            humidity_min=45.0,
            humidity_max=80.0,
        )
    }
    assert evaluate_alerts([nutrient_breach, climate_breach], relaxed) == []


def test_window_aggregates_5m_and_30m_out_of_range_minutes_and_rolling_store() -> None:
    from datetime import timedelta
    from src.spark.processor import (
        CropThresholds,
        RollingWindowStore,
        compute_out_of_range_minutes,
        compute_window_aggregates,
        sanitize_reading_inflight,
    )

    thresholds = {
        "BED-01": CropThresholds(
            zone_id="BED-01",
            crop_code="LETTUCE",
            ph_min=5.5,
            ph_max=6.5,
            ec_min=1.2,
            ec_max=1.8,
            water_temp_min=18.0,
            water_temp_max=24.0,
            air_temp_min=18.0,
            air_temp_max=26.0,
            humidity_min=55.0,
            humidity_max=75.0,
        )
    }

    store = RollingWindowStore(retention_minutes=35)
    t_old = datetime(2026, 11, 24, 7, 10, 0, tzinfo=timezone.utc)
    t_win1 = datetime(2026, 11, 24, 8, 2, 0, tzinfo=timezone.utc)
    t_win2 = datetime(2026, 11, 24, 8, 7, 0, tzinfo=timezone.utc)

    raw_batch = [
        # Old reading (>35m before t_win2) should be evicted
        {"device_id": "BED-01-NUT-1", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": t_old.strftime("%Y-%m-%dT%H:%M:%SZ"), "data": {"ph": 4.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0}},
        # Window 1 (08:00-08:05): two nutrient sensors + duplicate + impossible ph + climate
        {"device_id": "BED-01-NUT-1", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": "2026-11-24T08:02:00Z", "data": {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}},
        # Exact duplicate of NUT-1 should be deduplicated in RollingWindowStore
        {"device_id": "BED-01-NUT-1", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": "2026-11-24T08:02:00Z", "data": {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0}},
        {"device_id": "BED-01-NUT-2", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": "2026-11-24T08:02:00Z", "data": {"ph": 6.4, "ec_ms_cm": 1.1, "water_temp_c": 22.0}},
        {"device_id": "BED-01-NUT-2", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": "2026-11-24T08:02:30Z", "data": {"ph": 15.2, "ec_ms_cm": None, "water_temp_c": 22.0}},
        {"device_id": "BED-01-CLM-1", "device_type": "climate", "zone_id": "BED-01", "timestamp": "2026-11-24T08:02:00Z", "data": {"air_temp_c": 23.0, "humidity_pct": 65.0, "light_lux": 18000.0}},
        # Window 2 (08:05-08:10): clean readings inside range
        {"device_id": "BED-01-NUT-1", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": t_win2.strftime("%Y-%m-%dT%H:%M:%SZ"), "data": {"ph": 6.0, "ec_ms_cm": 1.6, "water_temp_c": 21.0}},
    ]
    cleaned = [c for c in (sanitize_reading_inflight(r) for r in raw_batch) if c is not None]
    retained = store.add_and_prune(cleaned)

    assert all(r.event_time_utc > t_old for r in retained)
    assert len(retained) == 5

    aggs = compute_window_aggregates(retained, window_sizes_min=(5, 30))
    win5 = [a for a in aggs if a.window_size_min == 5]
    win30 = [a for a in aggs if a.window_size_min == 30]
    assert len(win5) == 2
    assert len(win30) == 1

    first_5m = min(win5, key=lambda a: a.window_start)
    assert first_5m.window_start == datetime(2026, 11, 24, 8, 0, 0, tzinfo=timezone.utc)
    assert first_5m.window_end == first_5m.window_start + timedelta(minutes=5)
    assert first_5m.avg_ph == 6.6
    assert first_5m.avg_ec == 1.3
    assert first_5m.avg_air_temp == 23.0
    assert first_5m.sample_count == 4

    assert win30[0].window_start == datetime(2026, 11, 24, 8, 0, 0, tzinfo=timezone.utc)
    assert win30[0].window_end == datetime(2026, 11, 24, 8, 30, 0, tzinfo=timezone.utc)
    assert win30[0].avg_ph == 6.4

    oor_rows = compute_out_of_range_minutes(retained, thresholds)
    by_min = {row.bucket_minute: row for row in oor_rows}
    assert by_min[t_win1].ph_out_of_range is True
    assert by_min[t_win1].ec_out_of_range is False  # mean EC = (1.5 + 1.1)/2 = 1.3 (in 1.2..1.8)
    assert by_min[t_win2].ph_out_of_range is False
    assert by_min[t_win2].ec_out_of_range is False


def test_crop_threshold_repository_refreshes_cache_after_ttl() -> None:
    from src.spark.db import CropThresholdRepository
    from src.spark.processor import CropThresholds

    now_mono = [100.0]
    calls = [0]

    def fake_fetch() -> dict[str, CropThresholds]:
        calls[0] += 1
        ph_max = 6.5 if calls[0] == 1 else 6.8
        return {
            "BED-01": CropThresholds(
                zone_id="BED-01", crop_code="LETTUCE",
                ph_min=5.5, ph_max=ph_max, ec_min=1.2, ec_max=1.8,
                water_temp_min=18.0, water_temp_max=24.0,
                air_temp_min=18.0, air_temp_max=26.0,
                humidity_min=55.0, humidity_max=75.0,
            )
        }

    repo = CropThresholdRepository(ttl_seconds=30.0, fetcher=fake_fetch, clock=lambda: now_mono[0])
    assert repo.get_thresholds()["BED-01"].ph_max == 6.5
    now_mono[0] = 115.0
    assert repo.get_thresholds()["BED-01"].ph_max == 6.5
    assert calls[0] == 1
    now_mono[0] = 135.0
    assert repo.get_thresholds()["BED-01"].ph_max == 6.8
    assert calls[0] == 2


def test_docker_compose_adds_spark_streaming_within_ram_budget() -> None:
    import yaml

    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services", {})
    volumes = compose.get("volumes", {})

    forbidden_sidecars = {"phpmyadmin", "mongo-express", "kafka-ui", "ksqldb"}
    assert forbidden_sidecars.isdisjoint(services.keys())

    assert "spark-streaming" in services
    spark = services["spark-streaming"]
    assert spark["mem_limit"] in {"1024m", "1280m", "1536m"}
    depends = spark.get("depends_on", {})
    assert depends["kafka"]["condition"] == "service_healthy"
    assert depends["mysql"]["condition"] == "service_healthy"
    assert depends["postgres"]["condition"] == "service_healthy"
    assert "spark_checkpoints" in volumes


@pytest.mark.integration
def test_live_postgres_receives_spark_aggregates_alerts_and_oor_minutes() -> None:
    import psycopg2
    from src.etl.env import load_env_map

    env = load_env_map(PROJECT_ROOT)

    conn = psycopg2.connect(
        host="127.0.0.1",
        port=int(env.get("WAREHOUSE_PORT") or 5432),
        dbname=env.get("WAREHOUSE_DB") or "greenhouse_dw",
        user=env.get("WAREHOUSE_USER") or "dw_user",
        password=env.get("WAREHOUSE_PASSWORD") or "changeme_dw_pass",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT window_size_min FROM rt_zone_aggregates ORDER BY window_size_min")
            windows = [row[0] for row in cur.fetchall()]
            assert windows == [5, 30]

            cur.execute("SELECT COUNT(*), MIN(avg_ph), MAX(avg_ph) FROM rt_zone_aggregates WHERE avg_ph IS NOT NULL")
            agg_count, min_ph, max_ph = cur.fetchone()
            assert agg_count >= 2
            assert 0.0 <= float(min_ph) <= float(max_ph) <= 14.0

            cur.execute("SELECT COUNT(*) FROM rt_out_of_range_minutes")
            assert cur.fetchone()[0] >= 1

            cur.execute("SELECT COUNT(*) FROM rt_alerts")
            assert cur.fetchone()[0] >= 1
    finally:
        conn.close()


def test_evaluate_alerts_preserves_high_severity_against_same_minute_downgrade() -> None:
    from src.spark.processor import CropThresholds, evaluate_alerts, sanitize_reading_inflight

    thresholds = {
        "BED-01": CropThresholds(
            zone_id="BED-01",
            crop_code="LETTUCE",
            ph_min=5.5,
            ph_max=6.5,
            ec_min=1.2,
            ec_max=1.8,
            water_temp_min=18.0,
            water_temp_max=24.0,
            air_temp_min=18.0,
            air_temp_max=26.0,
            humidity_min=55.0,
            humidity_max=75.0,
        )
    }
    high_r = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-1",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": "2026-11-24T08:05:10Z",
            "data": {"ph": 7.5, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    medium_r = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-1",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": "2026-11-24T08:05:50Z",
            "data": {"ph": 6.7, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    assert high_r is not None and medium_r is not None

    alerts_high_then_med = evaluate_alerts([high_r, medium_r], thresholds)
    assert len(alerts_high_then_med) == 1
    assert alerts_high_then_med[0].severity == "high"
    assert alerts_high_then_med[0].observed_value == 7.5

    alerts_med_then_high = evaluate_alerts([medium_r, high_r], thresholds)
    assert len(alerts_med_then_high) == 1
    assert alerts_med_then_high[0].severity == "high"
    assert alerts_med_then_high[0].observed_value == 7.5


def test_rolling_window_store_ignores_future_skew_readings() -> None:
    from datetime import timedelta
    from src.spark.processor import RollingWindowStore, sanitize_reading_inflight

    now = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
    valid = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-1",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": (now - timedelta(minutes=2)).isoformat(),
            "data": {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    corrupt_future = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-2",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": (now + timedelta(days=1)).isoformat(),
            "data": {"ph": 6.1, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    assert valid is not None and corrupt_future is not None

    store = RollingWindowStore(retention_minutes=35, max_future_skew_minutes=5)
    retained = store.add_and_prune([valid, corrupt_future], now_utc=now)
    assert retained == [valid]


def test_postgres_serving_sink_sql_preserves_high_severity_and_oor_or() -> None:
    from src.spark.db import PostgresServingSink
    from src.spark.processor import AlertEvent, OutOfRangeMinute

    captured_sql: list[str] = []
    sink = PostgresServingSink()
    sink._execute_upsert = lambda sql, values, template=None: captured_sql.append(sql)  # type: ignore[method-assign]

    ts = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
    sink.upsert_alerts(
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
                triggered_at=ts,
            )
        ]
    )
    sink.upsert_out_of_range_minutes(
        [OutOfRangeMinute(zone_id="BED-01", bucket_minute=ts, ph_out_of_range=True, ec_out_of_range=False)]
    )

    assert len(captured_sql) == 2
    assert "WHEN rt_alerts.severity = 'high' OR EXCLUDED.severity = 'high'" in captured_sql[0]
    assert "rt_out_of_range_minutes.ph_out_of_range OR EXCLUDED.ph_out_of_range" in captured_sql[1]
    assert "rt_out_of_range_minutes.ec_out_of_range OR EXCLUDED.ec_out_of_range" in captured_sql[1]


def test_alert_event_to_dict_and_publish_alerts_filters_high_severity() -> None:
    import json
    from src.spark.kafka_sink import publish_alerts
    from src.spark.processor import AlertEvent

    ts = datetime(2026, 11, 24, 10, 0, 0)
    high_alert = AlertEvent(
        alert_id="BED-01-NUT-1:ph:202611241000",
        zone_id="BED-01",
        device_id="BED-01-NUT-1",
        crop_code="LETTUCE",
        metric_name="ph",
        observed_value=7.5,
        threshold_min=5.5,
        threshold_max=6.5,
        severity="high",
        triggered_at=ts,
    )
    medium_alert = AlertEvent(
        alert_id="BED-02-NUT-1:ph:202611241000",
        zone_id="BED-02",
        device_id="BED-02-NUT-1",
        crop_code="BOK_CHOY",
        metric_name="ph",
        observed_value=7.1,
        threshold_min=6.0,
        threshold_max=7.0,
        severity="medium",
        triggered_at=ts,
    )

    serialized = high_alert.to_dict()
    assert set(serialized.keys()) == {
        "alert_id",
        "zone_id",
        "device_id",
        "crop_code",
        "metric_name",
        "observed_value",
        "threshold_min",
        "threshold_max",
        "severity",
        "triggered_at",
    }
    assert serialized["triggered_at"] == "2026-11-24T10:00:00+00:00"

    class _FakeFuture:
        def __init__(self) -> None:
            self.awaited = False

        def get(self, timeout=None) -> None:
            self.awaited = True

    class _FakeProducer:
        def __init__(self) -> None:
            self.sent: list[tuple[str, bytes, bytes]] = []
            self.futures: list[_FakeFuture] = []
            self.flushed = False

        def send(self, topic: str, key: bytes, value: bytes):
            self.sent.append((topic, key, value))
            f = _FakeFuture()
            self.futures.append(f)
            return f

        def flush(self, timeout=None) -> None:
            self.flushed = True

    producer = _FakeProducer()
    count = publish_alerts(producer, "greenhouse.alerts", [high_alert, medium_alert], severity_filter="high")
    assert count == 1
    assert producer.flushed is True
    assert len(producer.sent) == 1
    assert producer.futures[0].awaited is True
    topic, key, raw_val = producer.sent[0]
    assert topic == "greenhouse.alerts"
    assert key == b"BED-01"
    assert json.loads(raw_val.decode("utf-8"))["alert_id"] == high_alert.alert_id


def test_filter_future_skew_readings_drops_future_before_alerts_and_window() -> None:
    from datetime import timedelta
    from src.spark.processor import (
        CropThresholds,
        evaluate_alerts,
        filter_future_skew_readings,
        sanitize_reading_inflight,
    )

    now = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
    valid = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-1",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": (now - timedelta(minutes=1)).isoformat(),
            "data": {"ph": 6.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    future_breach = sanitize_reading_inflight(
        {
            "device_id": "BED-01-NUT-2",
            "device_type": "nutrient",
            "zone_id": "BED-01",
            "timestamp": (now + timedelta(hours=2)).isoformat(),
            "data": {"ph": 8.0, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
        }
    )
    assert valid is not None and future_breach is not None

    filtered = filter_future_skew_readings([valid, future_breach], now_utc=now, max_future_skew_minutes=5)
    assert filtered == [valid]

    thresholds = {
        "BED-01": CropThresholds(
            zone_id="BED-01",
            crop_code="LETTUCE",
            ph_min=5.5,
            ph_max=6.5,
            ec_min=1.2,
            ec_max=1.8,
            water_temp_min=18.0,
            water_temp_max=24.0,
            air_temp_min=18.0,
            air_temp_max=26.0,
            humidity_min=55.0,
            humidity_max=75.0,
        )
    }
    assert evaluate_alerts(filtered, thresholds) == []
    assert filter_future_skew_readings([future_breach], now_utc=now, max_future_skew_minutes=5) == []
