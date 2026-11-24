from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


class _FakeInsertResult:
    def __init__(self, count: int) -> None:
        self.inserted_ids = list(range(count))


class _FakeDeleteResult:
    def __init__(self, deleted_count: int) -> None:
        self.deleted_count = deleted_count


class _FakeCollection:
    """In-memory MongoDB collection double supporting insert_many, count_documents, delete_many."""

    def __init__(self) -> None:
        self.docs: list[dict[str, Any]] = []

    def insert_many(self, docs: list[dict[str, Any]], ordered: bool = True) -> _FakeInsertResult:
        self.docs.extend(docs)
        return _FakeInsertResult(len(docs))

    def count_documents(self, filt: dict[str, Any]) -> int:
        return sum(1 for doc in self.docs if _matches(doc, filt))

    def delete_many(self, filt: dict[str, Any]) -> _FakeDeleteResult:
        before = len(self.docs)
        self.docs = [doc for doc in self.docs if not _matches(doc, filt)]
        return _FakeDeleteResult(before - len(self.docs))


def _matches(doc: dict[str, Any], filt: dict[str, Any]) -> bool:
    return all(doc.get(k) == v for k, v in filt.items())


def _parse_raw_ts(raw_ts: Any) -> tuple[datetime, str]:
    if isinstance(raw_ts, int):
        if raw_ts > 10_000_000_000:
            return datetime.fromtimestamp(raw_ts / 1000.0, tz=timezone.utc), "epoch_ms"
        return datetime.fromtimestamp(raw_ts, tz=timezone.utc), "epoch_s"
    if isinstance(raw_ts, str):
        if raw_ts.endswith("Z"):
            return datetime.fromisoformat(raw_ts[:-1] + "+00:00"), "utc_iso"
        return datetime.fromisoformat(raw_ts).astimezone(timezone.utc), "offset_iso"
    raise AssertionError(f"Unexpected timestamp format: {raw_ts!r}")


def _load_env() -> dict:
    from dotenv import dotenv_values

    return {
        **dotenv_values(PROJECT_ROOT / ".env.example"),
        **dotenv_values(PROJECT_ROOT / ".env"),
    }


def test_backfill_generates_7_days_20_devices_diurnal_oor_contrast_and_exact_manifest() -> None:
    from src.simulator.backfill import execute_backfill
    from src.simulator.catalog import DEFAULT_ZONES

    readings_coll = _FakeCollection()
    manifest_coll = _FakeCollection()
    end_utc = datetime(2026, 11, 24, 9, 0, 0, tzinfo=timezone.utc)

    summary = execute_backfill(
        readings_coll,
        manifest_coll,
        days=7,
        dirty_rate=0.05,
        end_utc=end_utc,
        seed=20260601,
        chunk_ticks=720,
    )

    assert summary.skipped is False
    assert summary.days == 7
    assert summary.ticks == 7 * 1440
    assert summary.readings_written == len(readings_coll.docs)
    assert summary.readings_written >= 201_600
    assert summary.manifest_entries_written == len(manifest_coll.docs)
    assert summary.manifest_entries_written > 0

    crops_by_zone = {z.zone_id: z.crop for z in DEFAULT_ZONES}
    physical_bounds = {
        "ph": (0.0, 14.0),
        "ec_ms_cm": (0.0, 10.0),
        "water_temp_c": (0.0, 50.0),
        "air_temp_c": (0.0, 60.0),
        "humidity_pct": (0.0, 100.0),
        "light_lux": (0.0, 150000.0),
    }

    seen_devices: set[str] = set()
    seen_zones: set[str] = set()
    seen_day_hours: set[tuple[Any, int]] = set()
    midday_lux: list[float] = []
    midnight_lux: list[float] = []
    afternoon_temp: list[float] = []
    predawn_temp: list[float] = []
    zone_oor_counts = {z.zone_id: 0 for z in DEFAULT_ZONES}

    observed_dirty = {
        "out_of_range": 0,
        "null_value": 0,
        "inconsistent_timestamp": 0,
        "duplicate_message": 0,
    }
    seen_dedup: set[tuple[str, str, str]] = set()

    for doc in readings_coll.docs:
        assert set(doc.keys()) == {
            "device_id",
            "device_type",
            "zone_id",
            "timestamp",
            "data",
            "ingested_at",
            "source",
        }
        assert doc["source"] == "backfill"

        dev_id = doc["device_id"]
        dev_type = doc["device_type"]
        zid = doc["zone_id"]
        seen_devices.add(dev_id)
        seen_zones.add(zid)

        ts_utc, ts_kind = _parse_raw_ts(doc["timestamp"])
        seen_day_hours.add((ts_utc.date(), ts_utc.hour))
        if ts_kind != "utc_iso":
            observed_dirty["inconsistent_timestamp"] += 1

        dedup_key = (dev_id, str(doc["timestamp"]), dev_type)
        is_duplicate = dedup_key in seen_dedup
        if is_duplicate:
            observed_dirty["duplicate_message"] += 1
        else:
            seen_dedup.add(dedup_key)

        data = doc["data"]
        if any(val is None for val in data.values()):
            observed_dirty["null_value"] += 1

        has_out_of_range = False
        for metric, (low, high) in physical_bounds.items():
            val = data.get(metric)
            if val is not None and (val < low or val > high):
                has_out_of_range = True
                break
        if has_out_of_range:
            observed_dirty["out_of_range"] += 1

        if dev_type == "climate" and not is_duplicate:
            lux = data.get("light_lux")
            air_temp = data.get("air_temp_c")
            if lux is not None and 0.0 <= lux <= 150000.0:
                if ts_utc.hour == 12:
                    midday_lux.append(lux)
                elif ts_utc.hour == 0:
                    midnight_lux.append(lux)
            if air_temp is not None and 0.0 <= air_temp <= 60.0:
                if ts_utc.hour == 14:
                    afternoon_temp.append(air_temp)
                elif ts_utc.hour == 4:
                    predawn_temp.append(air_temp)

        if dev_type == "nutrient" and not is_duplicate:
            crop = crops_by_zone[zid]
            ph = data.get("ph")
            ec = data.get("ec_ms_cm")
            ph_bad = ph is not None and 0.0 <= ph <= 14.0 and (ph < crop.ph_min or ph > crop.ph_max)
            ec_bad = ec is not None and 0.0 <= ec <= 10.0 and (ec < crop.ec_min or ec > crop.ec_max)
            if ph_bad or ec_bad:
                zone_oor_counts[zid] += 1

    assert len(seen_devices) == 20
    assert seen_zones == {"BED-01", "BED-02", "BED-03", "BED-04"}
    assert len(seen_day_hours) >= 168

    assert (sum(midday_lux) / len(midday_lux)) > 25000.0
    assert (sum(midnight_lux) / len(midnight_lux)) <= 5.0
    assert (sum(afternoon_temp) / len(afternoon_temp)) > (sum(predawn_temp) / len(predawn_temp)) + 3.0

    assert min(zone_oor_counts.values()) > 0
    assert max(zone_oor_counts.values()) > min(zone_oor_counts.values()) * 1.25

    manifest_by_type: dict[str, int] = {}
    for entry in manifest_coll.docs:
        assert entry["source"] == "backfill"
        dtype = entry["dirty_type"]
        manifest_by_type[dtype] = manifest_by_type.get(dtype, 0) + entry["injected_count"]

    for dtype, count in observed_dirty.items():
        assert count > 100, f"Expected substantial {dtype} injections across 7 days, got {count}"
    assert observed_dirty == manifest_by_type


def test_backfill_is_idempotent_and_recovers_from_partial_run() -> None:
    from src.simulator.backfill import execute_backfill

    readings_coll = _FakeCollection()
    manifest_coll = _FakeCollection()
    end_utc = datetime(2026, 11, 24, 9, 0, 0, tzinfo=timezone.utc)

    first = execute_backfill(
        readings_coll,
        manifest_coll,
        days=1,
        dirty_rate=0.05,
        end_utc=end_utc,
        seed=7,
        chunk_ticks=360,
    )
    assert first.skipped is False
    count_after_first = len(readings_coll.docs)
    manifest_after_first = len(manifest_coll.docs)
    assert count_after_first >= 28_800
    assert manifest_after_first > 0

    second = execute_backfill(
        readings_coll,
        manifest_coll,
        days=1,
        dirty_rate=0.05,
        end_utc=end_utc,
        seed=7,
        chunk_ticks=360,
    )
    assert second.skipped is True
    assert len(readings_coll.docs) == count_after_first
    assert len(manifest_coll.docs) == manifest_after_first

    # Simulate partial backfill + existing live documents; retry cleans only partial backfill rows
    partial_readings = _FakeCollection()
    partial_manifest = _FakeCollection()
    live_docs = [{"device_id": f"LIVE-{i}", "source": "live"} for i in range(10)]
    partial_docs = [{"device_id": f"PARTIAL-{i}", "source": "backfill"} for i in range(500)]
    partial_readings.insert_many(live_docs + partial_docs)

    recovered = execute_backfill(
        partial_readings,
        partial_manifest,
        days=1,
        dirty_rate=0.05,
        end_utc=end_utc,
        seed=7,
        chunk_ticks=360,
    )
    assert recovered.skipped is False
    assert partial_readings.count_documents({"source": "live"}) == 10
    assert partial_readings.count_documents({"source": "backfill"}) == recovered.readings_written
    assert recovered.readings_written >= 28_800

    # Partial manifest + empty backfill readings also cleans stale backfill manifest while keeping live manifest
    orphan_readings = _FakeCollection()
    orphan_manifest = _FakeCollection()
    orphan_manifest.insert_many(
        [
            {"source": "live", "dirty_type": "null_value", "injected_count": 2},
            {"source": "backfill", "dirty_type": "null_value", "injected_count": 999},
        ]
    )
    clean_retry = execute_backfill(
        orphan_readings,
        orphan_manifest,
        days=1,
        dirty_rate=0.05,
        end_utc=end_utc,
        seed=7,
        chunk_ticks=360,
    )
    assert clean_retry.skipped is False
    assert orphan_manifest.count_documents({"source": "live"}) == 1
    assert orphan_manifest.count_documents({"source": "backfill"}) == clean_retry.manifest_entries_written

    # Zero dirty_rate backfill must also remain idempotent on second execution
    zero_readings = _FakeCollection()
    zero_manifest = _FakeCollection()
    z1 = execute_backfill(zero_readings, zero_manifest, days=1, dirty_rate=0.0, end_utc=end_utc)
    z2 = execute_backfill(zero_readings, zero_manifest, days=1, dirty_rate=0.0, end_utc=end_utc)
    assert z1.skipped is False and z1.manifest_entries_written == 0
    assert z2.skipped is True

    # Invalid inputs raise before modifying existing collections
    import pytest

    for bad_kwargs in (
        {"days": 0},
        {"dirty_rate": 1.5},
        {"devices": ()},
    ):
        with pytest.raises(ValueError):
            execute_backfill(readings_coll, manifest_coll, end_utc=end_utc, **bad_kwargs)
    assert len(readings_coll.docs) == count_after_first


def test_load_catalog_from_mysql_retries_transient_errors_and_fails_fast_on_empty(monkeypatch) -> None:
    import pymysql
    import pytest
    from src.simulator.backfill import load_catalog_from_mysql
    from src.simulator.catalog import DEFAULT_DEVICES, DEFAULT_ZONES

    calls = {"n": 0}

    def _flaky_fetch(host, port, user, password, database, drift_map):
        calls["n"] += 1
        if calls["n"] < 2:
            raise pymysql.MySQLError("transient startup failure")
        # Verify explicit empty dict drift_map is respected (not overridden by defaults)
        zones = tuple(
            type(z)(z.zone_id, z.zone_name, z.crop, drift_map.get(z.zone_id, 1.0))
            for z in DEFAULT_ZONES
        )
        return zones, DEFAULT_DEVICES

    monkeypatch.setattr("src.simulator.backfill._fetch_catalog_once", _flaky_fetch)
    monkeypatch.setattr("time.sleep", lambda _secs: None)

    zones, devices = load_catalog_from_mysql(drift_by_zone={}, max_attempts=3)
    assert calls["n"] == 2
    assert all(z.drift_intensity == 1.0 for z in zones)
    assert len(devices) == 20

    empty_calls = {"n": 0}

    def _empty_catalog(*_args):
        empty_calls["n"] += 1
        raise RuntimeError("MySQL master catalog returned empty Zones or Devices")

    monkeypatch.setattr("src.simulator.backfill._fetch_catalog_once", _empty_catalog)
    with pytest.raises(RuntimeError, match="empty Zones or Devices"):
        load_catalog_from_mysql(max_attempts=5)
    assert empty_calls["n"] == 1


def test_mysql_catalog_loader_and_compose_init_backfill_contract(monkeypatch) -> None:
    import yaml
    from src.simulator.backfill import load_catalog_from_mysql

    env_vals = _load_env()
    monkeypatch.setenv("MYSQL_HOST", "127.0.0.1")
    monkeypatch.setenv("MYSQL_PORT", str(env_vals.get("MYSQL_PORT", "3306")))
    monkeypatch.setenv("MYSQL_USER", str(env_vals.get("MYSQL_USER", "pid_user")))
    monkeypatch.setenv("MYSQL_PASSWORD", str(env_vals.get("MYSQL_PASSWORD", "changeme_mysql_user")))
    monkeypatch.setenv("MYSQL_DATABASE", str(env_vals.get("MYSQL_DATABASE", "greenhouse_master")))

    zones, devices = load_catalog_from_mysql()
    assert len(zones) == 4
    assert len(devices) == 20
    assert len({z.drift_intensity for z in zones}) == 4

    compose_data = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    svc = compose_data["services"]["init-backfill"]
    assert svc["build"]["dockerfile"] == "src/simulator/Dockerfile"
    assert svc["command"] == ["python", "-m", "src.simulator.backfill_runner"]
    assert svc["restart"] == "no"
    assert svc["mem_limit"] == "256m"
    assert svc["depends_on"]["mysql"]["condition"] == "service_healthy"
    assert svc["depends_on"]["mongodb"]["condition"] == "service_healthy"
    assert "SIM_BACKFILL_DAYS" in svc["environment"]
    assert "SIM_DIRTY_RATE" in svc["environment"]

    reqs = (PROJECT_ROOT / "src" / "simulator" / "requirements.txt").read_text(encoding="utf-8")
    assert "pymysql" in reqs


def test_live_mongodb_contains_7day_backfill_and_manifest() -> None:
    from pymongo import MongoClient

    env_vals = _load_env()
    client = MongoClient(
        host="127.0.0.1",
        port=int(str(env_vals.get("MONGO_PORT", "27017"))),
        username=str(env_vals.get("MONGO_INITDB_ROOT_USERNAME", "root")),
        password=str(env_vals.get("MONGO_INITDB_ROOT_PASSWORD", "changeme_mongo")),
        authSource="admin",
        serverSelectionTimeoutMS=5000,
    )
    try:
        db = client[str(env_vals.get("MONGO_DB", "greenhouse_raw"))]
        readings = db[str(env_vals.get("MONGO_COLLECTION_READINGS", "sensor_readings"))]
        manifest = db[str(env_vals.get("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest"))]

        backfill_count = readings.count_documents({"source": "backfill"})
        live_count = readings.count_documents({"source": "live"})
        assert backfill_count >= 201_600
        assert live_count > 0

        devices = set(readings.distinct("device_id", {"source": "backfill"}))
        zones = set(readings.distinct("zone_id", {"source": "backfill"}))
        assert len(devices) == 20
        assert zones == {"BED-01", "BED-02", "BED-03", "BED-04"}

        manifest_docs = list(manifest.find({"source": "backfill"}))
        assert len(manifest_docs) == 16
        dirty_types = {doc["dirty_type"] for doc in manifest_docs}
        assert dirty_types == {
            "out_of_range",
            "null_value",
            "inconsistent_timestamp",
            "duplicate_message",
        }
        assert all(doc["injected_count"] > 0 for doc in manifest_docs)
        span = manifest_docs[0]["window_end"] - manifest_docs[0]["window_start"]
        assert span >= timedelta(days=6, hours=23)
    finally:
        client.close()
