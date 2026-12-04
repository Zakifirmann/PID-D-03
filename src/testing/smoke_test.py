"""Seam 3 full-stack automated smoke test and ADR-0001 RAM audit."""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
import json
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.request import Request, urlopen

import psycopg2
from pymongo import MongoClient

from src.etl.env import load_env_map
from src.etl.models import DIRTY_TYPES
from src.etl.warehouse import (
    SQL_RECOMMENDATIONS_PER_ZONE_PER_DAY,
    SQL_ZONE_MOST_OUT_OF_RANGE,
)
from src.spark.dosing_rules import normalize_utc

VALID_RECOMMENDATION_TYPES = frozenset({"ph_up", "ph_down", "add_nutrient", "add_water"})
VALID_TRIGGER_METRICS = frozenset({"ph", "ec_ms_cm"})
DEFAULT_GRAFANA_ZONE_SQLSTRING = "'BED-01','BED-02','BED-03','BED-04'"


def expand_grafana_sql(raw_sql: str, for_grafana_api: bool = False) -> str:
    """Expand Grafana template variables and optionally $__timeFilter macros for SQL checks."""
    sql = raw_sql.replace("${zone:sqlstring}", DEFAULT_GRAFANA_ZONE_SQLSTRING)
    if not for_grafana_api:
        sql = re.sub(
            r"\$__timeFilter\(([^)]+)\)",
            r"\1 >= NOW() - INTERVAL '7 days'",
            sql,
        )
    return sql

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DASHBOARD_JSON_DIR = (
    PROJECT_ROOT / "src" / "dashboard" / "grafana" / "provisioning" / "dashboards" / "json"
)

STEADY_CONTAINERS: Tuple[str, ...] = (
    "pid-mysql",
    "pid-postgres",
    "pid-mosquitto",
    "pid-kafka",
    "pid-mongodb",
    "pid-simulator",
    "pid-bridge",
    "pid-mongo-consumer",
    "pid-spark-streaming",
    "pid-airflow",
    "pid-grafana",
)

HEALTHY_CONTAINERS: Tuple[str, ...] = (
    "pid-mysql",
    "pid-postgres",
    "pid-mosquitto",
    "pid-kafka",
    "pid-mongodb",
    "pid-airflow",
    "pid-grafana",
)

_MEM_TOKEN_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([a-zA-Z]+)\s*$")
_UNIT_TO_MIB: Dict[str, float] = {
    "b": 1.0 / (1024.0 * 1024.0),
    "kb": 1000.0 / (1024.0 * 1024.0),
    "kib": 1.0 / 1024.0,
    "mb": (1000.0 * 1000.0) / (1024.0 * 1024.0),
    "mib": 1.0,
    "gb": (1000.0 * 1000.0 * 1000.0) / (1024.0 * 1024.0),
    "gib": 1024.0,
}


@dataclass(frozen=True)
class ContainerState:
    """Observed Docker runtime state and health status for a single container."""

    status: str
    health: str
    oom_killed: bool
    exit_code: int


@dataclass(frozen=True)
class ContainerMemStat:
    """Observed Docker container memory usage, limit, OOM flag, and status."""

    name: str
    mem_mib: float
    limit_mib: float
    oom_killed: bool
    status: str


@dataclass(frozen=True)
class RamAuditReport:
    """Summary of ADR-0001 combined stack RAM audit across containers."""

    containers: Tuple[ContainerMemStat, ...]
    total_mib: float
    total_gib: float
    max_gib: float
    oom_containers: Tuple[str, ...]
    within_budget: bool


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single end-to-end smoke verification check."""

    name: str
    passed: bool
    detail: str


def parse_mem_to_mib(raw_token: str) -> float:
    """Parse a Docker stats memory token or 'usage / limit' string into MiB."""
    usage_part = raw_token.split("/", 1)[0].strip()
    match = _MEM_TOKEN_RE.match(usage_part)
    if not match:
        raise ValueError(f"Unrecognized memory value: {raw_token!r}")
    value = float(match.group(1))
    unit = match.group(2).lower()
    if unit not in _UNIT_TO_MIB:
        raise ValueError(f"Unsupported memory unit {unit!r} in {raw_token!r}")
    return value * _UNIT_TO_MIB[unit]


def parse_kafka_offsets_total(stdout: str) -> int:
    """Sum end offsets across all topic:partition:offset lines."""
    total = 0
    for line in stdout.splitlines():
        text = line.strip()
        if not text:
            continue
        parts = text.split(":")
        if len(parts) >= 3 and parts[-1].isdigit():
            total += int(parts[-1])
    return total


def evaluate_ram_budget(
    stats: Sequence[ContainerMemStat],
    max_total_gib: float = 5.0,
) -> RamAuditReport:
    """Evaluate combined stack memory usage and OOM kill status against max_total_gib."""
    total_mib = sum(item.mem_mib for item in stats)
    total_gib = total_mib / 1024.0
    oom = tuple(item.name for item in stats if item.oom_killed)
    within_budget = bool(stats) and (total_gib <= max_total_gib) and (not oom)
    return RamAuditReport(
        containers=tuple(stats),
        total_mib=total_mib,
        total_gib=total_gib,
        max_gib=max_total_gib,
        oom_containers=oom,
        within_budget=within_budget,
    )


def verify_recommendation_traceability_and_cooldown(
    rec_rows: Sequence[Sequence[Any]],
    cooldown_rows: Sequence[Sequence[Any]],
) -> Tuple[bool, str]:
    """Verify all 14 traceability columns and Cooldown enforcement on emitted recommendations."""
    if not rec_rows:
        return False, "rt_recommendations has 0 rows"

    by_key: Dict[Tuple[str, str], List[Tuple[Any, Any, str]]] = {}
    for row in rec_rows:
        if len(row) != 14 or any(col is None for col in row):
            rec_id = row[0] if row else "unknown"
            return False, f"incomplete traceability on recommendation {rec_id}"

        rec_id, zone_id, _pump_id, rec_type, metric, _avg, t_min, t_max, samples, w_start, w_end, dose_ml, cd_until, created_at = row
        if rec_type not in VALID_RECOMMENDATION_TYPES or metric not in VALID_TRIGGER_METRICS:
            return False, f"invalid recommendation rule metadata on {rec_id}: {rec_type}/{metric}"
        if int(samples) <= 0 or float(dose_ml) <= 0.0 or float(t_min) >= float(t_max):
            return False, f"invalid numeric bounds on recommendation {rec_id}"

        w_start_utc = normalize_utc(w_start)
        w_end_utc = normalize_utc(w_end)
        cd_until_utc = normalize_utc(cd_until)
        created_utc = normalize_utc(created_at)
        if w_start_utc >= w_end_utc or cd_until_utc <= w_end_utc:
            return False, f"invalid window/cooldown timestamps on recommendation {rec_id}"

        by_key.setdefault((str(zone_id), str(rec_type)), []).append((created_utc, cd_until_utc, str(rec_id)))

    max_cd_by_key: Dict[Tuple[str, str], Any] = {}
    for key, events in by_key.items():
        events.sort(key=lambda item: item[0])
        prev_cd = None
        for created_utc, cd_until_utc, rec_id in events:
            if prev_cd is not None and created_utc < prev_cd:
                return False, f"Cooldown violated for {key} on {rec_id}: {created_utc.isoformat()} < {prev_cd.isoformat()}"
            prev_cd = cd_until_utc
        max_cd_by_key[key] = max(item[1] for item in events)

    stored_cd: Dict[Tuple[str, str], Any] = {
        (str(r[0]), str(r[1])): normalize_utc(r[2])
        for r in cooldown_rows
        if len(r) >= 3 and r[2] is not None
    }
    for key, expected_until in max_cd_by_key.items():
        actual_until = stored_cd.get(key)
        if actual_until is None or actual_until < expected_until:
            return False, f"rt_recommendation_cooldown missing/stale for {key}"

    return True, f"{len(rec_rows)} traceable recommendations across {len(by_key)} (Zone, type) keys"


def verify_dq_audit_reconciliation(
    audit_rows: Sequence[Sequence[Any]],
) -> Tuple[bool, str]:
    """Verify latest dq_audit_summary reconciliation per (source, dirty_type) for backfill and live."""
    latest: Dict[Tuple[str, str], Tuple[int, int, float, Any]] = {}
    for row in audit_rows:
        source, dtype, inj, det, rate, audited_at = row[0], row[1], int(row[2]), int(row[3]), float(row[4]), row[5]
        key = (str(source), str(dtype))
        prev = latest.get(key)
        if prev is None or audited_at > prev[3]:
            latest[key] = (inj, det, rate, audited_at)

    expected_types = set(DIRTY_TYPES)
    for src in ("backfill", "live"):
        present = {dtype for (s, dtype) in latest if s == src}
        if not expected_types.issubset(present):
            return False, f"dq_audit_summary missing {src} types: {sorted(expected_types - present)}"

    for dtype in DIRTY_TYPES:
        inj, det, rate, _ = latest[("backfill", dtype)]
        if inj <= 0 or inj != det or rate != 100.0:
            return False, f"backfill audit mismatch for {dtype}: {det}/{inj} ({rate}%)"

    live_inj = 0
    live_det = 0
    for dtype in DIRTY_TYPES:
        inj, det, _, _ = latest[("live", dtype)]
        if inj > 0 and det <= 0:
            return False, f"live audit detected 0 defects for {dtype} despite injected={inj}"
        live_inj += inj
        live_det += det
    if live_inj <= 0 or live_det <= 0:
        return False, f"live audit totals must be positive: injected={live_inj}, detected={live_det}"

    return True, f"backfill 4/4 @ 100.00%, live {live_det}/{live_inj}"


def _load_env() -> Dict[str, str]:
    return load_env_map(PROJECT_ROOT)


def _run_cmd(args: Sequence[str], timeout: int = 20) -> str:
    proc = subprocess.run(
        list(args),
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return proc.stdout


def _inspect_containers() -> Dict[str, ContainerState]:
    fmt = "{{.Name}}\t{{.State.Status}}\t{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}\t{{.State.OOMKilled}}\t{{.State.ExitCode}}"
    names = list(STEADY_CONTAINERS) + ["pid-init-backfill"]
    out = _run_cmd(["docker", "inspect", "--format", fmt, *names])
    info: Dict[str, ContainerState] = {}
    for line in out.splitlines():
        parts = line.strip().split("\t")
        if len(parts) != 5:
            continue
        name = parts[0].lstrip("/")
        info[name] = ContainerState(
            status=parts[1],
            health=parts[2],
            oom_killed=parts[3].lower() == "true",
            exit_code=int(parts[4]),
        )
    return info


def collect_docker_ram_audit(max_total_gib: float = 5.0) -> RamAuditReport:
    """Inspect steady-state containers and capture live docker stats RAM usage."""
    inspected = _inspect_containers()
    raw_stats = _run_cmd(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.MemUsage}}",
            *STEADY_CONTAINERS,
        ],
        timeout=30,
    )
    items: List[ContainerMemStat] = []
    for line in raw_stats.splitlines():
        parts = line.strip().split("\t")
        if len(parts) != 2:
            continue
        name, mem_pair = parts[0].strip(), parts[1].strip()
        usage_str, _, limit_str = mem_pair.partition("/")
        state = inspected.get(name, ContainerState("unknown", "none", False, 0))
        items.append(
            ContainerMemStat(
                name=name,
                mem_mib=parse_mem_to_mib(usage_str),
                limit_mib=parse_mem_to_mib(limit_str) if limit_str else 0.0,
                oom_killed=state.oom_killed,
                status=state.status,
            )
        )
    return evaluate_ram_budget(items, max_total_gib=max_total_gib)


def _wait_until(
    name: str,
    check_fn: Callable[[], Tuple[bool, str]],
    timeout_seconds: int,
    poll_interval_seconds: int,
) -> CheckResult:
    deadline = time.monotonic() + timeout_seconds
    last_detail = "not evaluated"
    while True:
        try:
            ok, detail = check_fn()
            last_detail = detail
            if ok:
                return CheckResult(name=name, passed=True, detail=detail)
        except Exception as exc:
            last_detail = f"waiting ({type(exc).__name__}: {exc})"

        if time.monotonic() >= deadline:
            return CheckResult(name=name, passed=False, detail=last_detail)
        time.sleep(poll_interval_seconds)


def _http_json(
    url: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    method: str = "GET",
    body: Optional[Dict[str, object]] = None,
) -> Tuple[int, object]:
    headers: Dict[str, str] = {}
    if username is not None and password is not None:
        token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        headers["Authorization"] = f"Basic {token}"
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    req = Request(url, data=data, headers=headers, method=method)
    with urlopen(req, timeout=10) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _connect_pg(env: Dict[str, str]) -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host="127.0.0.1",
        port=int(env.get("WAREHOUSE_PORT", "5432")),
        dbname=env.get("WAREHOUSE_DB", "greenhouse_dw"),
        user=env.get("WAREHOUSE_USER", "dw_user"),
        password=env.get("WAREHOUSE_PASSWORD", "changeme_dw_pass"),
        connect_timeout=5,
    )


def _connect_mongo(env: Dict[str, str]) -> MongoClient:
    return MongoClient(
        host="127.0.0.1",
        port=int(env.get("MONGO_PORT", "27017")),
        username=env.get("MONGO_INITDB_ROOT_USERNAME", "root"),
        password=env.get("MONGO_INITDB_ROOT_PASSWORD", "changeme_mongo"),
        authSource="admin",
        serverSelectionTimeoutMS=5000,
    )


def _check_containers_ready() -> Tuple[bool, str]:
    info = _inspect_containers()
    for name in STEADY_CONTAINERS:
        state = info.get(name)
        if state is None:
            return False, f"missing container {name}"
        if state.oom_killed:
            return False, f"{name} reported OOMKilled=true"
        if state.status != "running":
            return False, f"{name} status={state.status}"
        if name in HEALTHY_CONTAINERS and state.health != "healthy":
            return False, f"{name} health={state.health}"

    backfill = info.get("pid-init-backfill")
    if backfill is None:
        return False, "missing pid-init-backfill"
    if backfill.oom_killed or backfill.status != "exited" or backfill.exit_code != 0:
        return (
            False,
            f"pid-init-backfill status={backfill.status} exit={backfill.exit_code} oom={backfill.oom_killed}",
        )

    return True, "11 steady containers active/healthy + pid-init-backfill exited 0"


def _check_mongodb_live_and_backfill(env: Dict[str, str]) -> Tuple[bool, str]:
    client = _connect_mongo(env)
    try:
        db = client[env.get("MONGO_DB", "greenhouse_raw")]
        readings = db[env.get("MONGO_COLLECTION_READINGS", "sensor_readings")]
        manifest = db[env.get("MONGO_COLLECTION_MANIFEST", "dirty_injection_manifest")]

        live_count = readings.count_documents({"source": "live"})
        live_devices = len(readings.distinct("device_id", {"source": "live"}))
        live_zones = len(readings.distinct("zone_id", {"source": "live"}))
        bf_count = readings.count_documents({"source": "backfill"})
        bf_devices = len(readings.distinct("device_id", {"source": "backfill"}))
        bf_manifest_types = set(manifest.distinct("dirty_type", {"source": "backfill"}))
        live_manifest_count = manifest.count_documents({"source": "live"})

        if live_devices < 20 or live_zones < 4 or live_count < 20:
            return False, f"live readings incomplete: count={live_count}, devices={live_devices}"
        if bf_count < 201_600 or bf_devices < 20:
            return False, f"backfill readings incomplete: count={bf_count}, devices={bf_devices}"
        if not set(DIRTY_TYPES).issubset(bf_manifest_types):
            return False, f"backfill manifest missing types: {set(DIRTY_TYPES) - bf_manifest_types}"
        if live_manifest_count < 1:
            return False, "live Ground-Truth Manifest has 0 entries"

        return True, (
            f"live={live_count} ({live_devices} Devices/{live_zones} Zones), "
            f"backfill={bf_count} ({bf_devices} Devices), manifest backfill+live ready"
        )
    finally:
        client.close()


def _check_spark_and_kafka(env: Dict[str, str]) -> Tuple[bool, str]:
    conn = _connect_pg(env)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT window_size_min, COUNT(DISTINCT zone_id) FROM rt_zone_aggregates GROUP BY window_size_min"
            )
            win_counts = {int(r[0]): int(r[1]) for r in cur.fetchall()}
            if win_counts.get(5, 0) < 4 or win_counts.get(30, 0) < 4:
                return False, f"rt_zone_aggregates incomplete: {win_counts}"

            cur.execute("SELECT COUNT(*) FROM rt_alerts")
            alert_count = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(
                        SUM(
                            CASE WHEN ph_out_of_range THEN 1 ELSE 0 END
                            + CASE WHEN ec_out_of_range THEN 1 ELSE 0 END
                        ),
                        0
                    )
                FROM rt_out_of_range_minutes
                """
            )
            oor_count, oor_total_min = (int(v) for v in cur.fetchone())
            cur.execute(
                """
                SELECT zone_id, recommendation_type, cooldown_until
                FROM rt_recommendation_cooldown
                ORDER BY zone_id, recommendation_type
                """
            )
            cd_rows = cur.fetchall()
            cur.execute(
                """
                SELECT
                    rec_id, zone_id, pump_device_id, recommendation_type,
                    trigger_metric, trigger_avg_value, threshold_min, threshold_max,
                    sample_count, window_start, window_end, recommended_dose_ml,
                    cooldown_until, created_at
                FROM rt_recommendations
                ORDER BY zone_id, recommendation_type, created_at
                """
            )
            rec_rows = cur.fetchall()
            if alert_count < 1 or oor_count < 1 or oor_total_min <= 0 or not cd_rows or not rec_rows:
                return False, (
                    f"spark serving waiting: alerts={alert_count}, oor_rows={oor_count}, "
                    f"oor_min={oor_total_min}, recs={len(rec_rows)}, cooldowns={len(cd_rows)}"
                )
            rec_ok, rec_detail = verify_recommendation_traceability_and_cooldown(rec_rows, cd_rows)
            if not rec_ok:
                return False, rec_detail
    finally:
        conn.close()

    topic = env.get("KAFKA_TOPIC_RECOMMENDATIONS", "greenhouse.recommendations")
    offsets_raw = _run_cmd(
        [
            "docker",
            "exec",
            "pid-kafka",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "localhost:29092",
            "--topic",
            topic,
        ]
    )
    kafka_rec_count = parse_kafka_offsets_total(offsets_raw)
    if kafka_rec_count < 1:
        return False, f"Kafka topic {topic} has 0 messages"

    return True, (
        f"5m/30m zones=4/4, rt_alerts={alert_count}, rt_oor={oor_count} ({oor_total_min} min), "
        f"rt_recs={len(rec_rows)}, cooldowns={len(cd_rows)}, kafka_recs={kafka_rec_count}"
    )


def _check_airflow_and_warehouse(env: Dict[str, str]) -> Tuple[bool, str]:
    airflow_port = int(env.get("AIRFLOW_PORT", "8080"))
    airflow_user = env.get("AIRFLOW_ADMIN_USER", "admin")
    airflow_pass = env.get("AIRFLOW_ADMIN_PASSWORD", "changeme_airflow")
    base_url = f"http://127.0.0.1:{airflow_port}"

    status, health = _http_json(f"{base_url}/health")
    if (
        status != 200
        or not isinstance(health, dict)
        or health.get("metadatabase", {}).get("status") != "healthy"
        or health.get("scheduler", {}).get("status") != "healthy"
    ):
        return False, f"Airflow health not ready: {health}"

    dag_status, dag_info = _http_json(
        f"{base_url}/api/v1/dags/greenhouse_hourly_etl",
        username=airflow_user,
        password=airflow_pass,
    )
    if dag_status != 200 or not isinstance(dag_info, dict) or dag_info.get("is_paused") is not False:
        return False, f"Airflow DAG greenhouse_hourly_etl not active: {dag_info}"

    runs_status, runs_body = _http_json(
        f"{base_url}/api/v1/dags/greenhouse_hourly_etl/dagRuns?limit=10",
        username=airflow_user,
        password=airflow_pass,
    )
    dag_runs = runs_body.get("dag_runs", []) if isinstance(runs_body, dict) else []
    success_runs = [r for r in dag_runs if isinstance(r, dict) and r.get("state") == "success"]
    if runs_status != 200 or not success_runs:
        states = [r.get("state") for r in dag_runs if isinstance(r, dict)]
        return False, f"Airflow DAG greenhouse_hourly_etl awaiting successful run: {states}"

    conn = _connect_pg(env)
    try:
        with conn.cursor() as cur:
            counts: Dict[str, int] = {}
            for tbl in (
                "dim_crop",
                "dim_zone",
                "dim_device",
                "dim_time",
                "fact_zone_hourly",
                "fact_alert",
                "fact_recommendation",
            ):
                cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                counts[tbl] = int(cur.fetchone()[0])

            if (
                counts["dim_crop"] != 4
                or counts["dim_zone"] != 4
                or counts["dim_device"] != 20
                or counts["dim_time"] < 168
                or counts["fact_zone_hourly"] < 672
                or counts["fact_alert"] < 1
                or counts["fact_recommendation"] < 1
            ):
                return False, f"Star Schema awaiting startup DAG completion: {counts}"

            cur.execute(
                """
                SELECT DISTINCT ON (source, dirty_type)
                    source, dirty_type, injected_count, detected_count, detection_rate_pct, audited_at
                FROM dq_audit_summary
                ORDER BY source, dirty_type, audited_at DESC
                """
            )
            audit_rows = cur.fetchall()
            audit_ok, audit_detail = verify_dq_audit_reconciliation(audit_rows)
            if not audit_ok:
                return False, audit_detail

            cur.execute(SQL_ZONE_MOST_OUT_OF_RANGE)
            oor_rank = cur.fetchall()
            cur.execute(SQL_RECOMMENDATIONS_PER_ZONE_PER_DAY)
            daily_recs = cur.fetchall()
            if len(oor_rank) != 4 or int(oor_rank[0][5]) <= 0 or not daily_recs:
                return False, "Kriteria #3 analytical queries returned empty/zero results"
    finally:
        conn.close()

    top_zone, _, _, _, _, top_oor_min, top_alerts = oor_rank[0]
    return True, (
        f"Airflow healthy ({len(success_runs)} success run), Star Schema {counts}, "
        f"DQ Audit ({audit_detail}), top OOR Zone={top_zone} ({top_oor_min} min / {top_alerts} Alerts), "
        f"daily rec rows={len(daily_recs)}"
    )


def _check_grafana(env: Dict[str, str]) -> Tuple[bool, str]:
    port = int(env.get("GRAFANA_PORT", "3000"))
    user = env.get("GRAFANA_ADMIN_USER", "admin")
    password = env.get("GRAFANA_ADMIN_PASSWORD", "changeme_grafana")
    base = f"http://127.0.0.1:{port}"

    health_status, health_body = _http_json(f"{base}/api/health")
    if health_status != 200 or not isinstance(health_body, dict) or health_body.get("database") != "ok":
        return False, f"Grafana /api/health invalid: {health_body}"

    datasource_status, datasource_body = _http_json(
        f"{base}/api/datasources/uid/greenhouse-dw-postgres", username=user, password=password
    )
    if datasource_status != 200 or not isinstance(datasource_body, dict):
        return False, "Grafana datasource greenhouse-dw-postgres missing"

    search_status, search_body = _http_json(
        f"{base}/api/search?type=dash-db", username=user, password=password
    )
    if search_status != 200 or not isinstance(search_body, list):
        return False, "Grafana dashboard search failed"
    uids = {item.get("uid") for item in search_body if isinstance(item, dict)}
    expected_uids = ("greenhouse-realtime-monitor", "greenhouse-historical-analytics")
    if not set(expected_uids).issubset(uids):
        return False, f"Missing provisioned dashboards: {set(expected_uids) - uids}"

    for uid in expected_uids:
        dash_status, dash_body = _http_json(
            f"{base}/api/dashboards/uid/{uid}", username=user, password=password
        )
        if dash_status != 200 or not isinstance(dash_body, dict) or dash_body.get("dashboard", {}).get("uid") != uid:
            return False, f"Grafana /api/dashboards/uid/{uid} invalid (HTTP {dash_status})"

    panel_queries = 0
    for json_name in (
        "greenhouse-realtime-monitor.json",
        "greenhouse-historical-analytics.json",
    ):
        dash = json.loads((DASHBOARD_JSON_DIR / json_name).read_text(encoding="utf-8"))
        for panel in dash.get("panels", []):
            queries = [
                {
                    "refId": t.get("refId", "A"),
                    "datasource": {"type": "postgres", "uid": "greenhouse-dw-postgres"},
                    "rawSql": expand_grafana_sql(t["rawSql"], for_grafana_api=True),
                    "format": t.get("format", "table"),
                    "rawQuery": True,
                }
                for t in panel.get("targets", [])
                if t.get("rawSql")
            ]
            query_status, query_body = _http_json(
                f"{base}/api/ds/query",
                username=user,
                password=password,
                method="POST",
                body={"from": "now-7d", "to": "now", "queries": queries},
            )
            if query_status != 200 or not isinstance(query_body, dict):
                return False, f"Grafana /api/ds/query HTTP {query_status} on {panel.get('title')}"
            for ref_id, res in query_body.get("results", {}).items():
                if "error" in res or not res.get("frames"):
                    return False, f"Grafana panel error on {panel.get('title')} ({ref_id}): {res}"
            panel_queries += len(queries)

    return True, f"Grafana 200 OK, 2 dashboards provisioned, {panel_queries} panel queries valid"


def run_smoke_test(
    timeout_seconds: int = 360,
    poll_interval_seconds: int = 5,
    max_ram_gib: float = 5.0,
) -> Tuple[List[CheckResult], RamAuditReport]:
    """Run all Seam 3 end-to-end checks and the ADR-0001 RAM audit."""
    env = _load_env()
    checks: List[CheckResult] = [
        _wait_until("1. Containers & Init Backfill", _check_containers_ready, timeout_seconds, poll_interval_seconds),
        _wait_until("2. MongoDB Live + 7d Backfill & Manifest", lambda: _check_mongodb_live_and_backfill(env), timeout_seconds, poll_interval_seconds),
        _wait_until("3. Spark Streaming, Signature Dosing, Cooldown & Kafka", lambda: _check_spark_and_kafka(env), timeout_seconds, poll_interval_seconds),
        _wait_until("4. Airflow DAG, Star Schema, DQ Audit & Kriteria #3", lambda: _check_airflow_and_warehouse(env), timeout_seconds, poll_interval_seconds),
        _wait_until("5. Grafana Provisioned Dashboards & Query Proxy", lambda: _check_grafana(env), timeout_seconds, poll_interval_seconds),
    ]

    ram_report = collect_docker_ram_audit(max_total_gib=max_ram_gib)
    ram_detail = (
        f"{ram_report.total_mib:.2f} MiB ({ram_report.total_gib:.2f} GiB) / "
        f"{ram_report.max_gib:.2f} GiB across {len(ram_report.containers)} containers, "
        f"oom_containers={list(ram_report.oom_containers)}"
    )
    checks.append(
        CheckResult(
            name="6. Docker RAM Audit (ADR-0001)",
            passed=ram_report.within_budget,
            detail=ram_detail,
        )
    )
    return checks, ram_report


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint for Seam 3 automated smoke test and RAM audit."""
    parser = argparse.ArgumentParser(
        description="Run Seam 3 end-to-end pipeline smoke test and ADR-0001 RAM audit."
    )
    parser.add_argument("--timeout-seconds", type=int, default=360)
    parser.add_argument("--poll-interval-seconds", type=int, default=5)
    parser.add_argument("--max-ram-gib", type=float, default=5.0)
    args = parser.parse_args(list(argv) if argv is not None else None)

    checks, ram_report = run_smoke_test(
        timeout_seconds=args.timeout_seconds,
        poll_interval_seconds=args.poll_interval_seconds,
        max_ram_gib=args.max_ram_gib,
    )

    print("=== Seam 3 End-to-End Smoke Test ===", flush=True)
    for item in checks:
        tag = "PASS" if item.passed else "FAIL"
        print(f"[{tag}] {item.name}: {item.detail}", flush=True)

    print("\n=== Docker RAM Audit (docker stats --no-stream) ===", flush=True)
    for stat in ram_report.containers:
        print(
            f"  {stat.name:<22} {stat.mem_mib:8.2f} MiB / {stat.limit_mib:7.1f} MiB "
            f"(status={stat.status}, oom={stat.oom_killed})",
            flush=True,
        )
    print(
        f"TOTAL: {ram_report.total_mib:.2f} MiB ({ram_report.total_gib:.2f} GiB) "
        f"<= {ram_report.max_gib:.2f} GiB: {ram_report.within_budget}",
        flush=True,
    )

    return 0 if all(c.passed for c in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
