"""Apache Airflow @hourly DAG for Greenhouse ETL, Data Quality Audit, and Star Schema load."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.etl.pipeline import (
    StagedEtlMeta,
    task_load_star_schema_facts,
    task_run_pandas_etl_and_dq_audit,
    task_sync_master_dimensions,
)


def _sync_master_dimensions_callable(**_context: Any) -> Dict[str, int]:
    return task_sync_master_dimensions()


def _run_pandas_etl_and_dq_audit_callable(**context: Any) -> StagedEtlMeta:
    run_id = str(context.get("run_id") or "manual")
    return task_run_pandas_etl_and_dq_audit(run_key=run_id)


def _load_star_schema_facts_callable(**context: Any) -> Dict[str, int]:
    ti = context["ti"]
    staging_meta = ti.xcom_pull(task_ids="run_pandas_etl_and_dq_audit")
    if not isinstance(staging_meta, dict) or "staging_path" not in staging_meta:
        raise ValueError(f"Missing staging_path from run_pandas_etl_and_dq_audit: {staging_meta!r}")
    return task_load_star_schema_facts(
        staging_path=str(staging_meta["staging_path"]),
        pending_watermarks=staging_meta.get("pending_watermarks"),
    )


with DAG(
    dag_id="greenhouse_hourly_etl",
    description="Sync MySQL master dimensions, run Pandas DQ cleaning & audit, and load Star Schema",
    schedule="@hourly",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "greenhouse-etl",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["greenhouse", "etl", "star-schema"],
) as dag:
    sync_master_dimensions = PythonOperator(
        task_id="sync_master_dimensions",
        python_callable=_sync_master_dimensions_callable,
    )
    run_pandas_etl_and_dq_audit = PythonOperator(
        task_id="run_pandas_etl_and_dq_audit",
        python_callable=_run_pandas_etl_and_dq_audit_callable,
    )
    load_star_schema_facts = PythonOperator(
        task_id="load_star_schema_facts",
        python_callable=_load_star_schema_facts_callable,
    )

    sync_master_dimensions >> run_pandas_etl_and_dq_audit >> load_star_schema_facts
