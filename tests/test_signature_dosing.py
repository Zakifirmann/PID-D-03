from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def _make_thresholds() -> dict:
    from src.spark.processor import CropThresholds

    return {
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
        ),
        "BED-02": CropThresholds(
            zone_id="BED-02",
            crop_code="BOK_CHOY",
            ph_min=6.0,
            ph_max=7.0,
            ec_min=1.5,
            ec_max=2.2,
            water_temp_min=18.0,
            water_temp_max=25.0,
            air_temp_min=20.0,
            air_temp_max=28.0,
            humidity_min=55.0,
            humidity_max=80.0,
        ),
    }


def _nutrient_reading(zone_id: str, ts: datetime, ph: float, ec: float):
    from src.spark.processor import CleanedReading

    return CleanedReading(
        device_id=f"{zone_id}-NUT-1",
        device_type="nutrient",
        zone_id=zone_id,
        event_time_utc=ts,
        metrics={"ph": ph, "ec_ms_cm": ec, "water_temp_c": 21.5},
        was_inconsistent_ts=False,
    )


def test_evaluate_dosing_recommendations_emits_all_four_types_with_full_traceability() -> None:
    from src.spark.dosing_rules import (
        InMemoryCooldownStore,
        evaluate_dosing_recommendations,
    )

    now = datetime(2026, 11, 24, 9, 30, 0, tzinfo=timezone.utc)
    thresholds = _make_thresholds()
    pumps = {"BED-01": "BED-01-PUMP-1", "BED-02": "BED-02-PUMP-1"}

    # 1) BED-01: pH too high (> 6.5) AND EC too low (< 1.2) -> ph_down + add_nutrient
    # Include an older stale sample at now - 15m that must NOT enter the 10-minute rolling average.
    readings_a = [
        _nutrient_reading("BED-01", now - timedelta(minutes=15), ph=5.6, ec=2.0),
        _nutrient_reading("BED-01", now - timedelta(minutes=8), ph=6.8, ec=1.0),
        _nutrient_reading("BED-01", now - timedelta(minutes=4), ph=6.9, ec=1.1),
        _nutrient_reading("BED-01", now - timedelta(minutes=1), ph=7.0, ec=1.05),
    ]
    store_a = InMemoryCooldownStore()
    recs_a = evaluate_dosing_recommendations(
        readings_a,
        thresholds,
        store_a,
        now_utc=now,
        window_minutes=10,
        cooldown_minutes=15,
        pump_devices_by_zone=pumps,
    )
    by_type_a = {r.recommendation_type: r for r in recs_a}
    assert set(by_type_a.keys()) == {"ph_down", "add_nutrient"}

    ph_down = by_type_a["ph_down"]
    assert ph_down.zone_id == "BED-01"
    assert ph_down.pump_device_id == "BED-01-PUMP-1"
    assert ph_down.trigger_metric == "ph"
    assert ph_down.trigger_avg_value == 6.9
    assert ph_down.threshold_min == 5.5
    assert ph_down.threshold_max == 6.5
    assert ph_down.sample_count == 3
    assert ph_down.window_start == now - timedelta(minutes=10)
    assert ph_down.window_end == now
    assert ph_down.recommended_dose_ml > 0
    assert ph_down.cooldown_until == now + timedelta(minutes=15)
    assert ph_down.created_at == now
    assert ph_down.rec_id

    as_dict = ph_down.to_dict()
    expected_keys = {
        "rec_id",
        "zone_id",
        "pump_device_id",
        "recommendation_type",
        "trigger_metric",
        "trigger_avg_value",
        "threshold_min",
        "threshold_max",
        "sample_count",
        "window_start",
        "window_end",
        "recommended_dose_ml",
        "cooldown_until",
        "created_at",
    }
    assert set(as_dict.keys()) == expected_keys

    add_nut = by_type_a["add_nutrient"]
    assert add_nut.trigger_metric == "ec_ms_cm"
    assert add_nut.trigger_avg_value == 1.05
    assert add_nut.threshold_min == 1.2
    assert add_nut.threshold_max == 1.8
    assert add_nut.sample_count == 3

    # 2) BED-02: pH too low (< 6.0) AND EC too high (> 2.2) -> ph_up + add_water
    readings_b = [
        _nutrient_reading("BED-02", now - timedelta(minutes=6), ph=5.6, ec=2.5),
        _nutrient_reading("BED-02", now - timedelta(minutes=2), ph=5.7, ec=2.6),
    ]
    store_b = InMemoryCooldownStore()
    recs_b = evaluate_dosing_recommendations(
        readings_b,
        thresholds,
        store_b,
        now_utc=now,
        window_minutes=10,
        cooldown_minutes=15,
        pump_devices_by_zone=pumps,
    )
    by_type_b = {r.recommendation_type: r for r in recs_b}
    assert set(by_type_b.keys()) == {"ph_up", "add_water"}
    assert by_type_b["ph_up"].trigger_avg_value == 5.65
    assert by_type_b["add_water"].trigger_avg_value == 2.55

    # 3) Healthy in-range readings produce no recommendations
    healthy = [
        _nutrient_reading("BED-01", now - timedelta(minutes=3), ph=6.0, ec=1.5),
        _nutrient_reading("BED-02", now - timedelta(minutes=3), ph=6.5, ec=1.8),
    ]
    assert (
        evaluate_dosing_recommendations(
            healthy,
            thresholds,
            InMemoryCooldownStore(),
            now_utc=now,
            pump_devices_by_zone=pumps,
        )
        == []
    )


def test_dosing_window_includes_exact_boundaries_and_excludes_older_readings() -> None:
    from src.spark.dosing_rules import (
        InMemoryCooldownStore,
        evaluate_dosing_recommendations,
    )

    now = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
    window_start = now - timedelta(minutes=10)
    readings = [
        _nutrient_reading("BED-01", window_start - timedelta(seconds=1), ph=1.0, ec=1.5),
        _nutrient_reading("BED-01", window_start, ph=7.0, ec=1.5),
        _nutrient_reading("BED-01", now, ph=7.2, ec=1.5),
    ]

    recommendations = evaluate_dosing_recommendations(
        readings,
        _make_thresholds(),
        InMemoryCooldownStore(),
        now_utc=now,
        window_minutes=10,
    )

    assert len(recommendations) == 1
    recommendation = recommendations[0]
    assert recommendation.recommendation_type == "ph_down"
    assert recommendation.trigger_avg_value == 7.1
    assert recommendation.sample_count == 2


def test_cooldown_enforces_suppression_expiry_and_per_zone_type_isolation() -> None:
    from src.spark.dosing_rules import (
        InMemoryCooldownStore,
        evaluate_dosing_recommendations,
    )

    t0 = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
    thresholds = _make_thresholds()
    store = InMemoryCooldownStore()

    # Initial breach for BED-01 high pH -> emits ph_down
    first = evaluate_dosing_recommendations(
        [_nutrient_reading("BED-01", t0 - timedelta(minutes=1), ph=6.9, ec=1.5)],
        thresholds,
        store,
        now_utc=t0,
        cooldown_minutes=15,
    )
    assert [r.recommendation_type for r in first] == ["ph_down"]

    # At t0 + 5m: BED-01 ph_down is suppressed, while BED-01 add_nutrient and BED-02 ph_down emit
    at_5m = t0 + timedelta(minutes=5)
    second = evaluate_dosing_recommendations(
        [
            _nutrient_reading("BED-01", at_5m - timedelta(minutes=1), ph=6.95, ec=0.95),
            _nutrient_reading("BED-02", at_5m - timedelta(minutes=1), ph=7.3, ec=1.8),
        ],
        thresholds,
        store,
        now_utc=at_5m,
        cooldown_minutes=15,
    )
    assert {(r.zone_id, r.recommendation_type) for r in second} == {
        ("BED-01", "add_nutrient"),
        ("BED-02", "ph_down"),
    }

    # Right before cooldown_until (t0 + 14m59s), BED-01 ph_down remains suppressed
    just_before = t0 + timedelta(minutes=14, seconds=59)
    suppressed = evaluate_dosing_recommendations(
        [_nutrient_reading("BED-01", just_before - timedelta(seconds=30), ph=7.0, ec=1.5)],
        thresholds,
        store,
        now_utc=just_before,
        cooldown_minutes=15,
    )
    assert suppressed == []

    # At exact cooldown_until (t0 + 15m), BED-01 ph_down re-emits
    at_expiry = t0 + timedelta(minutes=15)
    re_emitted = evaluate_dosing_recommendations(
        [_nutrient_reading("BED-01", at_expiry - timedelta(seconds=30), ph=7.0, ec=1.5)],
        thresholds,
        store,
        now_utc=at_expiry,
        cooldown_minutes=15,
    )
    assert len(re_emitted) == 1
    assert re_emitted[0].recommendation_type == "ph_down"
    assert re_emitted[0].cooldown_until == at_expiry + timedelta(minutes=15)

    # Custom cooldown_minutes=2 suppresses at +1m59s and re-emits at +2m
    short_store = InMemoryCooldownStore()
    r0 = evaluate_dosing_recommendations(
        [_nutrient_reading("BED-01", t0, ph=5.1, ec=1.5)],
        thresholds,
        short_store,
        now_utc=t0,
        cooldown_minutes=2,
    )
    assert [r.recommendation_type for r in r0] == ["ph_up"]
    assert (
        evaluate_dosing_recommendations(
            [_nutrient_reading("BED-01", t0 + timedelta(minutes=1), ph=5.1, ec=1.5)],
            thresholds,
            short_store,
            now_utc=t0 + timedelta(minutes=1, seconds=59),
            cooldown_minutes=2,
        )
        == []
    )
    r2 = evaluate_dosing_recommendations(
        [_nutrient_reading("BED-01", t0 + timedelta(minutes=2), ph=5.1, ec=1.5)],
        thresholds,
        short_store,
        now_utc=t0 + timedelta(minutes=2),
        cooldown_minutes=2,
    )
    assert [r.recommendation_type for r in r2] == ["ph_up"]


def test_compose_gitattributes_and_spark_requirements_match_ticket_05_contract() -> None:
    import yaml

    compose_data = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    spark_svc = compose_data["services"]["spark-streaming"]
    env = spark_svc["environment"]
    assert "COOLDOWN_MINUTES" in env
    assert "KAFKA_TOPIC_RECOMMENDATIONS" in env
    assert spark_svc["mem_limit"] == "1280m"

    gitattributes_text = (PROJECT_ROOT / ".gitattributes").read_text(encoding="utf-8")
    assert "*.sh text eol=lf" in gitattributes_text

    reqs_text = (PROJECT_ROOT / "src" / "spark" / "requirements.txt").read_text(encoding="utf-8")
    assert "kafka-python-ng" in reqs_text


def _load_env() -> dict[str, str]:
    from src.etl.env import load_env_map

    return load_env_map(PROJECT_ROOT)


@pytest.mark.integration
def test_postgres_cooldown_store_pump_lookup_and_recommendations_upsert(monkeypatch) -> None:
    import psycopg2

    from src.spark.db import CropThresholdRepository, PostgresCooldownStore, PostgresServingSink
    from src.spark.dosing_rules import DosingRecommendation

    env_vals = _load_env()
    mysql_port = int(str(env_vals.get("MYSQL_PORT", "3306")))
    pg_port = int(str(env_vals.get("WAREHOUSE_PORT", "5432")))
    monkeypatch.setenv("MYSQL_HOST", "127.0.0.1")
    monkeypatch.setenv("MYSQL_PORT", str(mysql_port))
    monkeypatch.setenv("MYSQL_USER", str(env_vals.get("MYSQL_USER", "pid_user")))
    monkeypatch.setenv("MYSQL_PASSWORD", str(env_vals.get("MYSQL_PASSWORD", "changeme_mysql_user")))
    monkeypatch.setenv("MYSQL_DATABASE", str(env_vals.get("MYSQL_DATABASE", "greenhouse_master")))
    monkeypatch.setenv("WAREHOUSE_HOST", "127.0.0.1")
    monkeypatch.setenv("WAREHOUSE_PORT", str(pg_port))
    monkeypatch.setenv("WAREHOUSE_DB", str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")))
    monkeypatch.setenv("WAREHOUSE_USER", str(env_vals.get("WAREHOUSE_USER", "dw_user")))
    monkeypatch.setenv("WAREHOUSE_PASSWORD", str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")))

    repo = CropThresholdRepository()
    pumps = repo.get_pump_devices()
    assert pumps == {
        "BED-01": "BED-01-PUMP-1",
        "BED-02": "BED-02-PUMP-1",
        "BED-03": "BED-03-PUMP-1",
        "BED-04": "BED-04-PUMP-1",
    }

    now = datetime(2026, 11, 24, 11, 0, 0, tzinfo=timezone.utc)
    cooldown_until = now + timedelta(minutes=15)
    test_zone = "TEST-CD"
    test_rec_id = "TEST-REC-05"

    sink = PostgresServingSink()
    sink2 = PostgresServingSink()
    writer_store = PostgresCooldownStore(sink)
    reader_store = PostgresCooldownStore(sink2)

    conn = psycopg2.connect(
        host="127.0.0.1",
        port=pg_port,
        dbname=str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")),
        user=str(env_vals.get("WAREHOUSE_USER", "dw_user")),
        password=str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")),
    )
    try:
        writer_store.set_cooldown_until(test_zone, "ph_down", cooldown_until)
        persisted_until = reader_store.get_cooldown_until(test_zone, "ph_down")
        assert persisted_until == cooldown_until

        sample_rec = DosingRecommendation(
            rec_id=test_rec_id,
            zone_id=test_zone,
            pump_device_id="TEST-PUMP-1",
            recommendation_type="ph_down",
            trigger_metric="ph",
            trigger_avg_value=7.12,
            threshold_min=5.5,
            threshold_max=6.5,
            sample_count=5,
            window_start=now - timedelta(minutes=10),
            window_end=now,
            recommended_dose_ml=31.0,
            cooldown_until=cooldown_until,
            created_at=now,
        )
        sink.upsert_recommendations([sample_rec])

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pump_device_id, recommendation_type, trigger_metric, sample_count
                FROM rt_recommendations WHERE rec_id = %s
                """,
                (test_rec_id,),
            )
            row = cur.fetchone()
            assert row == ("TEST-PUMP-1", "ph_down", "ph", 5)
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM rt_recommendations WHERE rec_id = %s", (test_rec_id,))
                cur.execute("DELETE FROM rt_recommendation_cooldown WHERE zone_id = %s", (test_zone,))
            conn.commit()
        finally:
            conn.close()
            sink.close()
            sink2.close()


def test_deferred_cooldown_commit_naive_utc_and_kafka_publish_verification() -> None:
    import json
    import pytest

    from src.spark.dosing_rules import (
        InMemoryCooldownStore,
        commit_recommendation_cooldowns,
        evaluate_dosing_recommendations,
    )
    from src.spark.kafka_sink import publish_recommendations

    naive_now = datetime(2026, 11, 24, 12, 0, 0)
    thresholds = _make_thresholds()
    store = InMemoryCooldownStore()
    readings = [_nutrient_reading("BED-01", naive_now - timedelta(minutes=1), ph=7.0, ec=1.5)]

    # 1) When commit_cooldown=False and downstream sinks fail, retry still re-evaluates the recommendation
    first_try = evaluate_dosing_recommendations(
        readings,
        thresholds,
        store,
        now_utc=naive_now,
        commit_cooldown=False,
    )
    assert len(first_try) == 1
    assert first_try[0].to_dict()["created_at"].endswith("+00:00")
    assert store.get_cooldown_until("BED-01", "ph_down") is None

    retry_after_failure = evaluate_dosing_recommendations(
        readings,
        thresholds,
        store,
        now_utc=naive_now,
        commit_cooldown=False,
    )
    assert len(retry_after_failure) == 1

    # 2) Once committed, subsequent ticks within Cooldown are suppressed
    commit_recommendation_cooldowns(retry_after_failure, store)
    assert store.get_cooldown_until("BED-01", "ph_down") == datetime(
        2026, 11, 24, 12, 15, 0, tzinfo=timezone.utc
    )
    suppressed = evaluate_dosing_recommendations(
        readings,
        thresholds,
        store,
        now_utc=naive_now + timedelta(minutes=5),
        commit_cooldown=False,
    )
    assert suppressed == []

    # 3) Kafka publisher forwards key + 14-field JSON and awaits every future.get()
    class _FakeFuture:
        def __init__(self, exc=None) -> None:
            self.exc = exc
            self.waited_timeout = None

        def get(self, timeout=None):
            self.waited_timeout = timeout
            if self.exc is not None:
                raise self.exc
            return None

    class _FakeProducer:
        def __init__(self, fail_send: bool = False) -> None:
            self.sent = []
            self.flushed_timeout = None
            self.futures = []
            self.fail_send = fail_send

        def send(self, topic: str, key: bytes, value: bytes):
            self.sent.append((topic, key, value))
            future = _FakeFuture(RuntimeError("broker timeout") if self.fail_send else None)
            self.futures.append(future)
            return future

        def flush(self, timeout=None) -> None:
            self.flushed_timeout = timeout

    ok_producer = _FakeProducer()
    publish_recommendations(ok_producer, "greenhouse.recommendations", retry_after_failure)
    assert len(ok_producer.sent) == 1
    topic, key, raw_val = ok_producer.sent[0]
    assert topic == "greenhouse.recommendations"
    assert key == b"BED-01"
    decoded = json.loads(raw_val.decode("utf-8"))
    assert decoded["rec_id"] == retry_after_failure[0].rec_id
    assert ok_producer.flushed_timeout == 5.0
    assert ok_producer.futures[0].waited_timeout == 5.0

    failing_producer = _FakeProducer(fail_send=True)
    with pytest.raises(RuntimeError, match="broker timeout"):
        publish_recommendations(failing_producer, "greenhouse.recommendations", retry_after_failure)


@pytest.mark.integration
def test_live_postgres_contains_traceable_dosing_recommendations_and_cooldowns() -> None:
    import psycopg2

    env_vals = _load_env()
    conn = psycopg2.connect(
        host="127.0.0.1",
        port=int(str(env_vals.get("WAREHOUSE_PORT", "5432"))),
        dbname=str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")),
        user=str(env_vals.get("WAREHOUSE_USER", "dw_user")),
        password=str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    rec_id, zone_id, pump_device_id, recommendation_type,
                    trigger_metric, trigger_avg_value, threshold_min, threshold_max,
                    sample_count, window_start, window_end, recommended_dose_ml,
                    cooldown_until, created_at
                FROM rt_recommendations
                ORDER BY created_at DESC
                LIMIT 10
                """
            )
            rec_rows = cur.fetchall()
            cur.execute(
                """
                SELECT zone_id, recommendation_type, cooldown_until
                FROM rt_recommendation_cooldown
                """
            )
            cd_rows = cur.fetchall()
    finally:
        conn.close()

    assert len(rec_rows) >= 1
    assert len(cd_rows) >= 1
    for row in rec_rows:
        assert all(col is not None for col in row)
        assert row[3] in {"ph_up", "ph_down", "add_nutrient", "add_water"}
        assert row[8] >= 1
        assert float(row[11]) > 0.0
        assert row[12] > row[10]


def test_dosing_min_samples_suppresses_sparse_windows() -> None:
    from src.spark.dosing_rules import InMemoryCooldownStore, evaluate_dosing_recommendations

    now = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
    thresholds = _make_thresholds()
    sparse_readings = [
        _nutrient_reading("BED-01", now - timedelta(minutes=2), ph=7.2, ec=1.5),
        _nutrient_reading("BED-01", now - timedelta(minutes=1), ph=7.2, ec=1.5),
    ]

    store = InMemoryCooldownStore()
    assert (
        evaluate_dosing_recommendations(
            sparse_readings,
            thresholds,
            store,
            now_utc=now,
            min_samples=3,
        )
        == []
    )

    full_readings = sparse_readings + [
        _nutrient_reading("BED-01", now, ph=7.2, ec=1.5),
    ]
    recs = evaluate_dosing_recommendations(
        full_readings,
        thresholds,
        store,
        now_utc=now,
        min_samples=3,
    )
    assert len(recs) == 1
    assert recs[0].recommendation_type == "ph_down"
    assert recs[0].sample_count == 3


def test_postgres_cooldown_store_prefetch_serves_from_cache_and_clears() -> None:
    from src.spark.db import PostgresCooldownStore

    t0 = datetime(2026, 11, 24, 10, 15, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 11, 24, 10, 30, 0, tzinfo=timezone.utc)

    class _FakeSink:
        def __init__(self) -> None:
            self.fetch_all_calls = 0
            self.fetch_one_calls = 0
            self.execute_calls = 0

        def fetch_all(self, _sql: str, _params=()):
            self.fetch_all_calls += 1
            return [("BED-01", "ph_down", t0)]

        def fetch_one(self, _sql: str, _params):
            self.fetch_one_calls += 1
            return (t0,)

        def execute(self, _sql: str, _params) -> None:
            self.execute_calls += 1

    fake_sink = _FakeSink()
    store = PostgresCooldownStore(fake_sink)  # type: ignore[arg-type]

    store.prefetch_all()
    assert fake_sink.fetch_all_calls == 1
    assert store.get_cooldown_until("BED-01", "ph_down") == t0
    assert store.get_cooldown_until("BED-02", "ph_up") is None
    assert fake_sink.fetch_one_calls == 0

    store.set_cooldown_until("BED-02", "ph_up", t1)
    assert fake_sink.execute_calls == 1
    assert store.get_cooldown_until("BED-02", "ph_up") == t1
    assert fake_sink.fetch_one_calls == 0

    store.clear_cache()
    assert store.get_cooldown_until("BED-01", "ph_down") == t0
    assert fake_sink.fetch_one_calls == 1
