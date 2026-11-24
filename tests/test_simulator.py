from datetime import datetime, timedelta, timezone
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def test_clean_step_emits_twenty_valid_readings_and_empty_manifest() -> None:
    from src.simulator.generator import GreenhouseSimulator, topic_for_reading

    sim = GreenhouseSimulator(dirty_rate=0.0, seed=42)
    batch = sim.step(datetime(2026, 11, 20, 9, 15, 2, tzinfo=timezone.utc))

    assert len(batch.readings) == 20
    assert batch.manifest_entries == []

    counts_by_type: dict[str, int] = {}
    seen_devices: set[str] = set()
    seen_zones: set[str] = set()

    for reading in batch.readings:
        assert set(reading.keys()) == {"device_id", "device_type", "zone_id", "timestamp", "data"}
        assert reading["timestamp"] == "2026-11-20T09:15:02Z"
        seen_devices.add(reading["device_id"])
        seen_zones.add(reading["zone_id"])

        dev_type = reading["device_type"]
        counts_by_type[dev_type] = counts_by_type.get(dev_type, 0) + 1
        data = reading["data"]
        if dev_type == "nutrient":
            assert set(data.keys()) == {"ph", "ec_ms_cm", "water_temp_c"}
        elif dev_type == "climate":
            assert set(data.keys()) == {"air_temp_c", "humidity_pct", "light_lux"}
        elif dev_type == "pump":
            assert set(data.keys()) == {"pump_on", "dose_ml"}
            assert isinstance(data["pump_on"], bool)
        else:
            raise AssertionError(f"Unexpected device_type: {dev_type}")

        expected_topic = f"greenhouse/sensors/{reading['zone_id']}/{dev_type}/{reading['device_id']}"
        assert topic_for_reading(reading) == expected_topic

    assert len(seen_devices) == 20
    assert seen_zones == {"BED-01", "BED-02", "BED-03", "BED-04"}
    assert counts_by_type == {"nutrient": 8, "climate": 8, "pump": 4}


def test_diurnal_24h_cycle_follows_solar_pattern() -> None:
    from src.simulator.generator import GreenhouseSimulator

    sim = GreenhouseSimulator(dirty_rate=0.0, seed=7)
    base = datetime(2026, 11, 20, 0, 0, 0, tzinfo=timezone.utc)
    hourly_climate: dict[int, list[dict[str, float]]] = {}

    for hour in range(24):
        batch = sim.step(base + timedelta(hours=hour), dt_seconds=3600.0)
        hourly_climate[hour] = [r["data"] for r in batch.readings if r["device_type"] == "climate"]

    midday_lux = sum(d["light_lux"] for d in hourly_climate[12]) / len(hourly_climate[12])
    midnight_lux = sum(d["light_lux"] for d in hourly_climate[0]) / len(hourly_climate[0])
    assert midday_lux > 25000.0
    assert midnight_lux <= 5.0

    midday_temp = sum(d["air_temp_c"] for d in hourly_climate[14]) / len(hourly_climate[14])
    predawn_temp = sum(d["air_temp_c"] for d in hourly_climate[4]) / len(hourly_climate[4])
    assert midday_temp > predawn_temp + 3.0

    midday_hum = sum(d["humidity_pct"] for d in hourly_climate[14]) / len(hourly_climate[14])
    predawn_hum = sum(d["humidity_pct"] for d in hourly_climate[4]) / len(hourly_climate[4])
    assert midday_hum < predawn_hum - 5.0


def test_ph_and_ec_drift_triggers_pump_and_recovers() -> None:
    from src.simulator.catalog import DEFAULT_ZONES
    from src.simulator.generator import GreenhouseSimulator

    sim = GreenhouseSimulator(dirty_rate=0.0, seed=11)
    start = datetime(2026, 11, 20, 8, 0, 0, tzinfo=timezone.utc)
    crops = {z.zone_id: z.crop for z in DEFAULT_ZONES}

    saw_ph_breach: set[str] = set()
    saw_ec_breach: set[str] = set()
    saw_pump_active: set[str] = set()
    saw_recovery_after_breach: set[str] = set()

    for step_idx in range(360):
        batch = sim.step(start + timedelta(minutes=step_idx), dt_seconds=60.0)
        for r in batch.readings:
            zid = r["zone_id"]
            crop = crops[zid]
            if r["device_type"] == "nutrient":
                ph = r["data"]["ph"]
                ec = r["data"]["ec_ms_cm"]
                if ph < crop.ph_min or ph > crop.ph_max:
                    saw_ph_breach.add(zid)
                if ec < crop.ec_min or ec > crop.ec_max:
                    saw_ec_breach.add(zid)
                if (
                    zid in saw_ph_breach
                    and zid in saw_pump_active
                    and crop.ph_min <= ph <= crop.ph_max
                    and crop.ec_min <= ec <= crop.ec_max
                ):
                    saw_recovery_after_breach.add(zid)
            elif r["device_type"] == "pump" and r["data"]["pump_on"]:
                assert r["data"]["dose_ml"] > 0.0
                saw_pump_active.add(zid)

    assert len(saw_ph_breach) >= 2
    assert len(saw_ec_breach) >= 2
    assert len(saw_pump_active) >= 2
    assert len(saw_recovery_after_breach) >= 2


def test_dirty_data_injection_matches_ground_truth_manifest_with_zero_leakage() -> None:
    from src.simulator.catalog import InMemoryManifestSink
    from src.simulator.generator import GreenhouseSimulator

    physical_bounds = {
        "ph": (0.0, 14.0),
        "ec_ms_cm": (0.0, 10.0),
        "water_temp_c": (0.0, 50.0),
        "air_temp_c": (0.0, 60.0),
        "humidity_pct": (0.0, 100.0),
        "light_lux": (0.0, 150000.0),
    }

    sim = GreenhouseSimulator(dirty_rate=0.20, seed=99, source="live", run_id="test-run")
    sink = InMemoryManifestSink()
    start = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)

    all_readings: list[dict] = []
    for tick in range(100):
        batch = sim.step(start + timedelta(seconds=tick), dt_seconds=1.0)
        all_readings.extend(batch.readings)
        sink.write_manifest(batch.manifest_entries)

    observed_counts = {
        "out_of_range": 0,
        "null_value": 0,
        "inconsistent_timestamp": 0,
        "duplicate_message": 0,
    }
    ts_variants: set[str] = set()
    seen_keys: set[tuple[str, str, str]] = set()

    for reading in all_readings:
        assert set(reading.keys()) == {"device_id", "device_type", "zone_id", "timestamp", "data"}

        ts = reading["timestamp"]
        if isinstance(ts, int):
            observed_counts["inconsistent_timestamp"] += 1
            ts_variants.add("epoch_ms" if ts > 10_000_000_000 else "epoch_s")
        elif isinstance(ts, str) and ts.endswith("+07:00"):
            observed_counts["inconsistent_timestamp"] += 1
            ts_variants.add("wib_iso")
        else:
            assert isinstance(ts, str) and ts.endswith("Z")

        dedup_key = (reading["device_id"], str(ts), reading["device_type"])
        if dedup_key in seen_keys:
            observed_counts["duplicate_message"] += 1
        else:
            seen_keys.add(dedup_key)

        data = reading["data"]
        if any(value is None for value in data.values()):
            observed_counts["null_value"] += 1

        for metric, (low, high) in physical_bounds.items():
            val = data.get(metric)
            if val is not None and (val < low or val > high):
                observed_counts["out_of_range"] += 1
                break

    manifest_totals = sink.totals_by_type()
    assert ts_variants == {"epoch_s", "epoch_ms", "wib_iso"}
    for dirty_type, count in observed_counts.items():
        assert count > 5, f"Expected >5 {dirty_type} injections, got {count}"
    assert observed_counts == manifest_totals


def test_docker_compose_includes_mosquitto_and_simulator_within_budget() -> None:
    import yaml

    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services", {})

    assert "mosquitto" in services
    assert services["mosquitto"]["image"] == "eclipse-mosquitto:2"
    assert "healthcheck" in services["mosquitto"]
    assert services["mosquitto"]["mem_limit"] == "64m"

    assert "simulator" in services
    assert services["simulator"]["mem_limit"] == "128m"
    depends = services["simulator"].get("depends_on", {})
    assert depends["mosquitto"]["condition"] == "service_healthy"


def test_next_tick_timestamp_prevents_sleep_jitter_collisions() -> None:
    from src.simulator.generator import next_tick_timestamp

    t1 = next_tick_timestamp(datetime(2026, 11, 24, 8, 0, 0, 998000, tzinfo=timezone.utc), None)
    t2 = next_tick_timestamp(datetime(2026, 11, 24, 8, 0, 0, 999500, tzinfo=timezone.utc), t1)
    assert t1 == datetime(2026, 11, 24, 8, 0, 0, tzinfo=timezone.utc)
    assert t2 == datetime(2026, 11, 24, 8, 0, 1, tzinfo=timezone.utc)
