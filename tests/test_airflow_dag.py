from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import uuid

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def _load_env() -> dict:
    from dotenv import dotenv_values

    return {
        **dotenv_values(PROJECT_ROOT / ".env.example"),
        **dotenv_values(PROJECT_ROOT / ".env"),
    }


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


def test_linear_airflow_task_callables_stage_load_and_stay_idempotent(tmp_path) -> None:
    import psycopg2

    from src.etl.pipeline import (
        task_load_star_schema_facts,
        task_run_pandas_etl_and_dq_audit,
        task_sync_master_dimensions,
    )
    from src.etl.warehouse import WarehouseLoader

    env_vals = _load_env()
    conn = psycopg2.connect(
        host="127.0.0.1",
        port=int(str(env_vals.get("WAREHOUSE_PORT", "5432"))),
        dbname=str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")),
        user=str(env_vals.get("WAREHOUSE_USER", "dw_user")),
        password=str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")),
    )
    schema_name = f"airflow_test_{uuid.uuid4().hex[:10]}"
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
        loader = WarehouseLoader(conn=conn)
        wib_ts = datetime(2026, 11, 20, 10, 1, 0, tzinfo=timezone.utc).astimezone(
            timezone(timedelta(hours=7))
        ).isoformat()
        raw_by_source = {
            "backfill": [
                {
                    "device_id": "BED-01-NUT-1",
                    "device_type": "nutrient",
                    "zone_id": "BED-01",
                    "timestamp": "2026-11-20T10:00:00Z",
                    "data": {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
                    "source": "backfill",
                },
                {
                    "device_id": "BED-01-NUT-1",
                    "device_type": "nutrient",
                    "zone_id": "BED-01",
                    "timestamp": wib_ts,
                    "data": {"ph": 6.8, "ec_ms_cm": 1.5, "water_temp_c": 21.0},
                    "source": "backfill",
                },
                {
                    "device_id": "BED-02-NUT-1",
                    "device_type": "nutrient",
                    "zone_id": "BED-02",
                    "timestamp": "2026-11-20T10:00:00Z",
                    "data": {"ph": 15.2, "ec_ms_cm": 1.8, "water_temp_c": 22.0},
                    "source": "backfill",
                },
            ],
            "live": [
                {
                    "device_id": "BED-02-NUT-1",
                    "device_type": "nutrient",
                    "zone_id": "BED-02",
                    "timestamp": "2026-11-20T11:00:00Z",
                    "data": {"ph": 6.4, "ec_ms_cm": 1.8, "water_temp_c": 22.0},
                    "source": "live",
                }
            ],
        }
        manifest_by_source = {
            "backfill": [
                {"run_id": "bf-t08", "source": "backfill", "dirty_type": "inconsistent_timestamp", "zone_id": "BED-01", "injected_count": 1},
                {"run_id": "bf-t08", "source": "backfill", "dirty_type": "out_of_range", "zone_id": "BED-02", "injected_count": 1},
            ],
            "live": [],
        }

        def _counts() -> dict[str, int]:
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
            res: dict[str, int] = {}
            with conn.cursor() as cur:
                for tbl in tables:
                    cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                    res[tbl] = int(cur.fetchone()[0])
            return res

        # Run 1 across all 3 linear tasks
        dim_counts = task_sync_master_dimensions(catalog=catalog, loader=loader)
        assert dim_counts == {"dim_crop": 2, "dim_zone": 2, "dim_device": 6}

        etl_meta = task_run_pandas_etl_and_dq_audit(
            run_key="manual__2026-11-24T00:00:00+00:00",
            staging_dir=tmp_path,
            raw_by_source=raw_by_source,
            manifest_by_source=manifest_by_source,
            loader=loader,
        )
        staging_path = Path(etl_meta["staging_path"])
        assert staging_path.exists()
        assert etl_meta["cleaned_rows_by_source"] == {"backfill": 2, "live": 1}
        assert etl_meta["quarantined_rows_by_source"] == {"backfill": 1, "live": 0}
        assert etl_meta["dq_audit_rows"] == 8

        fact_counts_1 = task_load_star_schema_facts(
            staging_path=str(staging_path),
            cooldown_minutes=15,
            catalog=catalog,
            loader=loader,
        )
        assert not staging_path.exists(), "Staging file must be cleaned up after fact load"
        assert fact_counts_1 == {
            "dim_time": 2,
            "fact_zone_hourly": 2,
            "fact_alert": 2,
            "fact_recommendation": 1,
        }
        counts_run1 = _counts()

        # Run 2 on identical input must remain 100% idempotent
        task_sync_master_dimensions(catalog=catalog, loader=loader)
        etl_meta_2 = task_run_pandas_etl_and_dq_audit(
            run_key="manual__2026-11-24T01:00:00+00:00",
            staging_dir=tmp_path,
            raw_by_source=raw_by_source,
            manifest_by_source=manifest_by_source,
            loader=loader,
        )
        task_load_star_schema_facts(
            staging_path=etl_meta_2["staging_path"],
            cooldown_minutes=15,
            catalog=catalog,
            loader=loader,
        )
        counts_run2 = _counts()
        assert counts_run1 == counts_run2
        assert counts_run1["dq_audit_summary"] == 8

        # Transient failure in task_load_star_schema_facts must preserve staging_path for Airflow retry
        import pytest

        etl_meta_3 = task_run_pandas_etl_and_dq_audit(
            run_key="retry_preserve_test",
            staging_dir=tmp_path,
            raw_by_source=raw_by_source,
            manifest_by_source=manifest_by_source,
            loader=loader,
        )
        retry_staging = Path(etl_meta_3["staging_path"])

        class _FailingLoader:
            def sync_master_dimensions(self, _catalog):
                raise RuntimeError("transient warehouse failure")

        with pytest.raises(RuntimeError, match="transient warehouse failure"):
            task_load_star_schema_facts(
                staging_path=str(retry_staging),
                cooldown_minutes=15,
                catalog=catalog,
                loader=_FailingLoader(),
            )
        assert retry_staging.exists(), "Staging file must survive failed attempt for retry"
        task_load_star_schema_facts(
            staging_path=str(retry_staging),
            cooldown_minutes=15,
            catalog=catalog,
            loader=loader,
        )
        assert not retry_staging.exists()
        assert _counts() == counts_run1
    finally:
        conn.rollback()
        try:
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            conn.commit()
        finally:
            conn.close()


def test_airflow_dag_ast_and_compose_dockerfile_entrypoint_contract() -> None:
    import ast
    import yaml

    dag_path = PROJECT_ROOT / "src" / "dags" / "greenhouse_hourly_etl.py"
    assert dag_path.exists(), "src/dags/greenhouse_hourly_etl.py must exist"
    dag_source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(dag_source)

    dag_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "DAG"
    ]
    assert len(dag_calls) == 1
    dag_kw = {kw.arg: ast.literal_eval(kw.value) for kw in dag_calls[0].keywords if kw.arg in {"dag_id", "schedule", "catchup"}}
    assert dag_kw.get("dag_id") == "greenhouse_hourly_etl"
    assert dag_kw.get("schedule") == "@hourly"
    assert dag_kw.get("catchup") is False

    op_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "PythonOperator"
    ]
    task_ids = [
        kw.value.value
        for call in op_calls
        for kw in call.keywords
        if kw.arg == "task_id" and isinstance(kw.value, ast.Constant)
    ]
    assert task_ids == [
        "sync_master_dimensions",
        "run_pandas_etl_and_dq_audit",
        "load_star_schema_facts",
    ]
    assert "sync_master_dimensions >> run_pandas_etl_and_dq_audit >> load_star_schema_facts" in dag_source

    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert "airflow" in services
    assert "redis" not in services
    assert "airflow-worker" not in services
    assert "celery" not in " ".join(services.keys()).lower()

    af = services["airflow"]
    assert af["build"]["dockerfile"] == "src/airflow/Dockerfile"
    assert af["mem_limit"] == "1280m"
    assert "healthcheck" in af
    assert af["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert af["depends_on"]["mysql"]["condition"] == "service_healthy"
    assert af["depends_on"]["mongodb"]["condition"] == "service_healthy"
    assert af["depends_on"]["init-backfill"]["condition"] == "service_completed_successfully"

    env = af["environment"]
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    assert "postgresql+psycopg2://" in env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
    assert "_PIP_ADDITIONAL_REQUIREMENTS" not in env

    dockerfile_text = (PROJECT_ROOT / "src" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM apache/airflow:2.8.1" in dockerfile_text
    assert "pip install" in dockerfile_text

    reqs_text = (PROJECT_ROOT / "src" / "airflow" / "requirements.txt").read_text(encoding="utf-8")
    assert "pymongo" in reqs_text
    assert "PyMySQL" in reqs_text

    entrypoint_text = (PROJECT_ROOT / "src" / "airflow" / "entrypoint.sh").read_text(encoding="utf-8")
    assert "airflow db migrate" in entrypoint_text
    assert 'DAG_ID="greenhouse_hourly_etl"' in entrypoint_text
    assert "airflow dags unpause" in entrypoint_text
    assert "startup_initial_load" in entrypoint_text

