from pathlib import Path
import re
import psycopg2
import pymysql
import pytest
import yaml
from dotenv import dotenv_values


PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_EXAMPLE_PATH = PROJECT_ROOT / ".env.example"
ENV_PATH = PROJECT_ROOT / ".env"
COMPOSE_PATH = PROJECT_ROOT / "docker-compose.yml"


def _load_runtime_env() -> dict[str, str]:
    from src.etl.env import load_env_map

    return load_env_map(PROJECT_ROOT)


def _parse_mem_limit_mb(raw_limit: str) -> float:
    match = re.fullmatch(r"(\d+(?:\.\d+)?)([kmg]?)b?", str(raw_limit).strip().lower())
    assert match, f"Unrecognized mem_limit format: {raw_limit!r}"
    value = float(match.group(1))
    unit = match.group(2)
    if unit == "g":
        return value * 1024.0
    if unit == "k":
        return value / 1024.0
    return value


def test_env_example_matches_spec_contract() -> None:
    assert ENV_EXAMPLE_PATH.exists(), ".env.example must exist"
    env = dotenv_values(ENV_EXAMPLE_PATH)

    expected_values = {
        "COOLDOWN_MINUTES": "15",
        "SIM_DEVICE_COUNT": "20",
        "SIM_RATE_HZ": "1.0",
        "SIM_DIRTY_RATE": "0.05",
        "SIM_BACKFILL_DAYS": "7",
        "MONGO_COLLECTION_READINGS": "sensor_readings",
        "MONGO_COLLECTION_MANIFEST": "dirty_injection_manifest",
        "MYSQL_DATABASE": "greenhouse_master",
        "WAREHOUSE_DB": "greenhouse_dw",
        "AIRFLOW_DB_NAME": "airflow",
        "GRAFANA_PORT": "3000",
    }
    for key, expected in expected_values.items():
        assert env.get(key) == expected, f"Expected {key}={expected}, got {env.get(key)!r}"

    assert "DASHBOARD_PORT" not in env, "Rejected Flask DASHBOARD_PORT must not be present (ADR-0002)"
    assert "MONGO_COLLECTION" not in env, "Use MONGO_COLLECTION_READINGS and MONGO_COLLECTION_MANIFEST"

    password_keys = [k for k in env if "PASSWORD" in k]
    assert password_keys, "Expected password placeholder keys in .env.example"
    for key in password_keys:
        value = env[key] or ""
        assert value.startswith("changeme_"), f"{key} must use a changeme_ placeholder, got {value!r}"


def test_docker_compose_foundation_respects_adr_guardrails() -> None:
    assert COMPOSE_PATH.exists(), "docker-compose.yml must exist"
    compose = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    services = compose.get("services", {})

    assert "mysql" in services and services["mysql"]["image"] == "mysql:8.0"
    assert "postgres" in services and services["postgres"]["image"] == "postgres:15"

    forbidden_sidecars = {"phpmyadmin", "mongo-express", "kafka-ui", "ksqldb"}
    assert forbidden_sidecars.isdisjoint(services.keys()), (
        f"Forbidden UI sidecars present: {forbidden_sidecars & set(services.keys())}"
    )

    total_mem_mb = 0.0
    for name in ("mysql", "postgres"):
        svc = services[name]
        assert "mem_limit" in svc, f"{name} must declare explicit mem_limit (ADR-0001)"
        mem_mb = _parse_mem_limit_mb(svc["mem_limit"])
        assert mem_mb <= 512.0, f"{name} mem_limit {svc['mem_limit']} exceeds 512m budget"
        total_mem_mb += mem_mb
        assert "healthcheck" in svc, f"{name} must declare a healthcheck"

    assert total_mem_mb <= 1024.0
    volumes = compose.get("volumes", {})
    assert "mysql_data" in volumes and "postgres_data" in volumes


@pytest.mark.integration
def test_mysql_master_data_seeded_with_crops_zones_and_devices() -> None:
    env = _load_runtime_env()
    conn = pymysql.connect(
        host="127.0.0.1",
        port=int(env["MYSQL_PORT"] or 3306),
        user=env["MYSQL_USER"] or "pid_user",
        password=env["MYSQL_PASSWORD"] or "changeme_mysql_user",
        database=env["MYSQL_DATABASE"] or "greenhouse_master",
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM crops ORDER BY crop_code")
            crops = cur.fetchall()
            assert len(crops) == 4
            crops_by_code = {row["crop_code"]: row for row in crops}
            expected_crops = {
                "LETTUCE": {
                    "ph_min": 5.5, "ph_max": 6.5, "ec_min": 1.2, "ec_max": 1.8,
                    "water_temp_min": 18.0, "water_temp_max": 24.0,
                    "air_temp_min": 18.0, "air_temp_max": 26.0,
                    "humidity_min": 55.0, "humidity_max": 75.0,
                },
                "BOK_CHOY": {
                    "ph_min": 6.0, "ph_max": 7.0, "ec_min": 1.5, "ec_max": 2.2,
                    "water_temp_min": 18.0, "water_temp_max": 25.0,
                    "air_temp_min": 20.0, "air_temp_max": 28.0,
                    "humidity_min": 55.0, "humidity_max": 80.0,
                },
                "WATER_SPINACH": {
                    "ph_min": 5.5, "ph_max": 6.5, "ec_min": 1.4, "ec_max": 2.0,
                    "water_temp_min": 20.0, "water_temp_max": 26.0,
                    "air_temp_min": 22.0, "air_temp_max": 30.0,
                    "humidity_min": 60.0, "humidity_max": 80.0,
                },
                "CHERRY_TOMATO": {
                    "ph_min": 5.8, "ph_max": 6.5, "ec_min": 2.0, "ec_max": 2.4,
                    "water_temp_min": 19.0, "water_temp_max": 25.0,
                    "air_temp_min": 20.0, "air_temp_max": 29.0,
                    "humidity_min": 50.0, "humidity_max": 75.0,
                },
            }
            assert set(crops_by_code.keys()) == set(expected_crops.keys())
            for code, expected_bounds in expected_crops.items():
                row = crops_by_code[code]
                actual_bounds = {field: float(row[field]) for field in expected_bounds}
                assert actual_bounds == expected_bounds, f"Mismatch for {code}: {actual_bounds} != {expected_bounds}"
                assert 18.0 <= actual_bounds["air_temp_min"] < actual_bounds["air_temp_max"] <= 30.0
                assert 50.0 <= actual_bounds["humidity_min"] < actual_bounds["humidity_max"] <= 80.0

            cur.execute("SELECT zone_id, crop_code FROM zones ORDER BY zone_id")
            zones = cur.fetchall()
            assert [(z["zone_id"], z["crop_code"]) for z in zones] == [
                ("BED-01", "LETTUCE"),
                ("BED-02", "BOK_CHOY"),
                ("BED-03", "WATER_SPINACH"),
                ("BED-04", "CHERRY_TOMATO"),
            ]

            cur.execute("SELECT device_id, device_type, zone_id FROM devices ORDER BY device_id")
            devices = cur.fetchall()
            assert len(devices) == 20
            counts_by_type: dict[str, int] = {}
            for d in devices:
                counts_by_type[d["device_type"]] = counts_by_type.get(d["device_type"], 0) + 1
            assert counts_by_type == {"nutrient": 8, "climate": 8, "pump": 4}
    finally:
        conn.close()


@pytest.mark.integration
def test_postgres_dual_databases_and_warehouse_schema_ready() -> None:
    env = _load_runtime_env()
    pg_port = int(env["POSTGRES_PORT"] or 5432)

    airflow_conn = psycopg2.connect(
        host="127.0.0.1",
        port=pg_port,
        dbname=env["AIRFLOW_DB_NAME"] or "airflow",
        user=env["AIRFLOW_DB_USER"] or "airflow",
        password=env["AIRFLOW_DB_PASSWORD"] or "changeme_airflow_db",
    )
    airflow_conn.close()

    dw_conn = psycopg2.connect(
        host="127.0.0.1",
        port=pg_port,
        dbname=env["WAREHOUSE_DB"] or "greenhouse_dw",
        user=env["WAREHOUSE_USER"] or "dw_user",
        password=env["WAREHOUSE_PASSWORD"] or "changeme_dw_pass",
    )
    try:
        with dw_conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
                """
            )
            tables = {row[0] for row in cur.fetchall()}
            expected_tables = {
                "dim_crop",
                "dim_zone",
                "dim_device",
                "dim_time",
                "fact_zone_hourly",
                "fact_alert",
                "fact_recommendation",
                "rt_zone_aggregates",
                "rt_alerts",
                "rt_out_of_range_minutes",
                "rt_recommendations",
                "rt_recommendation_cooldown",
                "dq_audit_summary",
                "etl_watermark",
            }
            assert expected_tables.issubset(tables), f"Missing tables: {expected_tables - tables}"

            # Verify idempotent upsert contract inside a rolled-back transaction
            for crop_name in ("Test Crop", "Test Crop Updated"):
                cur.execute(
                    """
                    INSERT INTO dim_crop (
                        crop_code, crop_name, ph_min, ph_max, ec_min, ec_max,
                        water_temp_min, water_temp_max, air_temp_min, air_temp_max,
                        humidity_min, humidity_max
                    ) VALUES ('TEST_CROP', %s, 5.5, 6.5, 1.2, 1.8, 18.0, 24.0, 18.0, 26.0, 55.0, 75.0)
                    ON CONFLICT (crop_code) DO UPDATE SET crop_name = EXCLUDED.crop_name;
                    """,
                    (crop_name,),
                )
            cur.execute("SELECT crop_name FROM dim_crop WHERE crop_code = 'TEST_CROP'")
            assert cur.fetchone()[0] == "Test Crop Updated"

            for cooldown_minutes in (15, 10):
                cur.execute(
                    """
                    INSERT INTO rt_recommendation_cooldown (zone_id, recommendation_type, cooldown_until)
                    VALUES ('BED-01', 'ph_down', NOW() + (%s * INTERVAL '1 minute'))
                    ON CONFLICT (zone_id, recommendation_type)
                    DO UPDATE SET cooldown_until = EXCLUDED.cooldown_until, updated_at = NOW();
                    """,
                    (cooldown_minutes,),
                )
            cur.execute("SELECT COUNT(*) FROM rt_recommendation_cooldown WHERE zone_id = 'BED-01' AND recommendation_type = 'ph_down'")
            assert cur.fetchone()[0] == 1
        dw_conn.rollback()
    finally:
        dw_conn.close()
