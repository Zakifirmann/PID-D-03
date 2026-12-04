import base64
import json
from pathlib import Path
import re
import sys
from urllib.request import Request, urlopen

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

PROVISIONING_DIR = PROJECT_ROOT / "src" / "dashboard" / "grafana" / "provisioning"
DATASOURCE_YML = PROVISIONING_DIR / "datasources" / "postgres.yml"
DASHBOARD_YML = PROVISIONING_DIR / "dashboards" / "dashboards.yml"
REALTIME_JSON = PROVISIONING_DIR / "dashboards" / "json" / "greenhouse-realtime-monitor.json"
HISTORICAL_JSON = PROVISIONING_DIR / "dashboards" / "json" / "greenhouse-historical-analytics.json"

AVOID_TERMS = (
    "block",
    "rack",
    "tank",
    "bed-group",
    "plant",
    "vegetable",
    "species",
    "node",
    "hardware",
    "unit",
    "log",
    "packet",
    "payload",
    "record",
    "warning",
    "alarm",
    "notification",
    "action",
    "command",
    "dosing alert",
    "throttle",
    "debounce",
    "lockout",
    "downtime",
    "violation time",
    "excursion length",
    "noise",
    "corruption",
    "fake error",
    "answer key",
    "cheat flag",
    "debug label",
    "cleaning log",
    "error report",
    "validation dump",
)


def _load_dashboards() -> tuple[dict, dict]:
    return (
        json.loads(REALTIME_JSON.read_text(encoding="utf-8")),
        json.loads(HISTORICAL_JSON.read_text(encoding="utf-8")),
    )


def _iter_panel_targets(dashboard: dict) -> list[tuple[str, dict]]:
    items: list[tuple[str, dict]] = []
    for panel in dashboard.get("panels", []):
        title = panel.get("title", "")
        for target in panel.get("targets", []):
            items.append((title, target))
    return items


def _load_env() -> dict[str, str]:
    from src.etl.env import load_env_map

    return load_env_map(PROJECT_ROOT)


def _grafana_http_json(
    method: str,
    path: str,
    base_url: str,
    auth_token: str,
    body: dict | None = None,
) -> tuple[int, dict | list]:
    headers = {"Authorization": f"Basic {auth_token}"}
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    req = Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    with urlopen(req, timeout=10) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def test_grafana_provisioning_dashboards_and_compose_contract() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert "grafana" in services
    assert "flask" not in " ".join(services.keys()).lower()

    gf = services["grafana"]
    assert gf["image"] == "grafana/grafana:10.4.2"
    assert gf["mem_limit"] == "256m"
    assert gf["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert "healthcheck" in gf
    assert any(
        "/etc/grafana/provisioning" in str(vol)
        for vol in gf.get("volumes", [])
    )
    assert "grafana_data" in compose.get("volumes", {})

    assert DATASOURCE_YML.exists(), "postgres.yml datasource provisioning must exist"
    ds_cfg = yaml.safe_load(DATASOURCE_YML.read_text(encoding="utf-8"))
    ds_list = ds_cfg.get("datasources", [])
    assert len(ds_list) == 1
    ds = ds_list[0]
    assert ds["uid"] == "greenhouse-dw-postgres"
    assert ds["type"] == "postgres"
    assert ds["isDefault"] is True
    assert "${WAREHOUSE_PASSWORD}" in ds["secureJsonData"]["password"]

    assert DASHBOARD_YML.exists(), "dashboards.yml provider provisioning must exist"
    db_prov = yaml.safe_load(DASHBOARD_YML.read_text(encoding="utf-8"))
    providers = db_prov.get("providers", [])
    assert len(providers) == 1
    assert providers[0]["options"]["path"] == "/etc/grafana/provisioning/dashboards/json"

    assert REALTIME_JSON.exists(), "greenhouse-realtime-monitor.json must exist"
    assert HISTORICAL_JSON.exists(), "greenhouse-historical-analytics.json must exist"
    rt, hist = _load_dashboards()

    assert rt["title"] == "Greenhouse Real-Time Monitor"
    assert rt["refresh"] == "5s"
    assert hist["title"] == "Greenhouse Historical Analytics & Data Quality"
    assert hist["time"]["from"] == "now-7d"

    rt_targets = _iter_panel_targets(rt)
    hist_targets = _iter_panel_targets(hist)
    assert len(rt_targets) >= 7
    assert len(hist_targets) >= 7

    rt_sql_blob = "\n".join(t["rawSql"] for _, t in rt_targets if t.get("rawSql"))
    for token in (
        "rt_zone_aggregates",
        "rt_alerts",
        "rt_out_of_range_minutes",
        "rt_recommendations",
        "rt_recommendation_cooldown",
        "water_temp_status",
        "air_temp_status",
        "humidity_status",
    ):
        assert token in rt_sql_blob, f"Real-Time dashboard must include {token}"

    hist_sql_blob = "\n".join(t["rawSql"] for _, t in hist_targets if t.get("rawSql"))
    for token in (
        "fact_zone_hourly",
        "fact_alert",
        "fact_recommendation",
        "dq_audit_summary",
        "avg_water_temp",
        "backfill",
        "live",
    ):
        assert token in hist_sql_blob, f"Historical dashboard must include {token}"

    for dash in (rt, hist):
        texts_to_check = [dash["title"], *dash.get("tags", [])]
        texts_to_check.extend(panel["title"] for panel in dash["panels"])
        for text in texts_to_check:
            lowered = str(text).lower()
            for avoided in AVOID_TERMS:
                assert not re.search(rf"\b{re.escape(avoided)}\b", lowered), (
                    f"Text {text!r} contains avoided term {avoided!r}"
                )
        for _, target in _iter_panel_targets(dash):
            assert target["datasource"]["uid"] == "greenhouse-dw-postgres"


@pytest.mark.integration
def test_all_dashboard_sql_queries_execute_cleanly_in_postgres() -> None:
    import psycopg2
    from src.testing.smoke_test import expand_grafana_sql

    env_vals = _load_env()
    conn = psycopg2.connect(
        host="127.0.0.1",
        port=int(str(env_vals.get("WAREHOUSE_PORT", "5432"))),
        dbname=str(env_vals.get("WAREHOUSE_DB", "greenhouse_dw")),
        user=str(env_vals.get("WAREHOUSE_USER", "dw_user")),
        password=str(env_vals.get("WAREHOUSE_PASSWORD", "changeme_dw_pass")),
    )
    rt, hist = _load_dashboards()
    try:
        with conn.cursor() as cur:
            for dash in (rt, hist):
                for title, target in _iter_panel_targets(dash):
                    cur.execute(expand_grafana_sql(target["rawSql"], for_grafana_api=False))
                    assert cur.fetchall() is not None, f"Query failed for panel {title!r}"
    finally:
        conn.close()


@pytest.mark.integration
def test_live_grafana_api_serves_provisioned_dashboards_and_executes_all_panels() -> None:
    env_vals = _load_env()
    grafana_port = int(str(env_vals.get("GRAFANA_PORT", "3000")))
    grafana_user = str(env_vals.get("GRAFANA_ADMIN_USER", "admin"))
    grafana_pass = str(env_vals.get("GRAFANA_ADMIN_PASSWORD", "changeme_grafana"))
    base_url = f"http://127.0.0.1:{grafana_port}"
    auth_token = base64.b64encode(f"{grafana_user}:{grafana_pass}".encode("utf-8")).decode("ascii")

    health_status, health_body = _grafana_http_json("GET", "/api/health", base_url, auth_token)
    assert health_status == 200
    assert health_body["database"] == "ok"

    ds_status, ds_body = _grafana_http_json(
        "GET", "/api/datasources/uid/greenhouse-dw-postgres", base_url, auth_token
    )
    assert ds_status == 200
    assert ds_body["type"] == "grafana-postgresql-datasource"

    search_status, search_body = _grafana_http_json("GET", "/api/search?type=dash-db", base_url, auth_token)
    assert search_status == 200
    uids = {item["uid"]: item["title"] for item in search_body}
    assert uids["greenhouse-realtime-monitor"] == "Greenhouse Real-Time Monitor"
    assert uids["greenhouse-historical-analytics"] == "Greenhouse Historical Analytics & Data Quality"

    for uid in ("greenhouse-realtime-monitor", "greenhouse-historical-analytics"):
        d_status, d_body = _grafana_http_json("GET", f"/api/dashboards/uid/{uid}", base_url, auth_token)
        assert d_status == 200
        assert d_body["dashboard"]["uid"] == uid

    from src.testing.smoke_test import expand_grafana_sql

    rt, hist = _load_dashboards()
    for dash in (rt, hist):
        for panel in dash["panels"]:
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
            q_status, q_body = _grafana_http_json(
                "POST",
                "/api/ds/query",
                base_url,
                auth_token,
                {"from": "now-7d", "to": "now", "queries": queries},
            )
            assert q_status == 200, f"Grafana query failed for {panel['title']!r}"
            for ref_id, res in q_body["results"].items():
                assert "error" not in res, f"Panel {panel['title']!r} ({ref_id}) error: {res.get('error')}"
                assert res.get("frames"), f"Panel {panel['title']!r} ({ref_id}) returned no frames"


def test_realtime_panel1_and_panel8_sql_contracts() -> None:
    rt, _ = _load_dashboards()
    panels_by_id = {panel["id"]: panel for panel in rt["panels"]}

    panel1 = panels_by_id[1]
    mappings = panel1["fieldConfig"]["overrides"][0]["properties"][1]["value"]
    mapped_keys = {k for entry in mappings for k in entry.get("options", {}).keys()}
    assert {"OPTIMAL", "OUT_OF_RANGE", "PENDING_SYNC", "NO_DATA"}.issubset(mapped_keys)

    panel1_sql = panel1["targets"][0]["rawSql"]
    for col in ("avg_ph", "avg_ec", "avg_water_temp", "avg_air_temp", "avg_humidity"):
        assert f"WHEN a.{col} IS NULL THEN 'NO_DATA'" in panel1_sql

    panel8_sql = panels_by_id[8]["targets"][0]["rawSql"]
    assert "ROW_NUMBER() OVER" in panel8_sql
    assert "PARTITION BY r.zone_id, r.recommendation_type" in panel8_sql
    assert "r.rec_rank = 1" in panel8_sql
    assert "rt_recommendation_cooldown" in panel8_sql
    assert "cooldown_status" in panel8_sql
    assert "cooldown_remaining_seconds" in panel8_sql


def test_dashboards_define_zone_templating_and_timefilter_and_expand_helper() -> None:
    from src.testing.smoke_test import expand_grafana_sql

    rt, hist = _load_dashboards()
    for dash in (rt, hist):
        vars_list = dash.get("templating", {}).get("list", [])
        assert len(vars_list) == 1
        zone_var = vars_list[0]
        assert zone_var["name"] == "zone"
        assert zone_var["includeAll"] is True
        assert zone_var["multi"] is True
        assert "dim_zone" in zone_var["query"]
        assert "rt_zone_aggregates" in zone_var["query"]
        assert "BED-01" in zone_var["query"]

    rt_panels = {p["id"]: p for p in rt["panels"]}
    for pid in range(1, 9):
        for target in rt_panels[pid]["targets"]:
            assert "${zone:sqlstring}" in target["rawSql"]
    for pid in range(2, 7):
        for target in rt_panels[pid]["targets"]:
            assert "$__timeFilter(" in target["rawSql"]

    hist_panels = {p["id"]: p for p in hist["panels"]}
    for pid in range(1, 8):
        for target in hist_panels[pid]["targets"]:
            assert "${zone:sqlstring}" in target["rawSql"]
    for pid in range(1, 8):
        for target in hist_panels[pid]["targets"]:
            assert "$__timeFilter(dt.full_timestamp_utc)" in target["rawSql"]

    sample_sql = "SELECT * FROM t WHERE $__timeFilter(ts) AND zone_id IN (${zone:sqlstring});"
    api_sql = expand_grafana_sql(sample_sql, for_grafana_api=True)
    assert "$__timeFilter(ts)" in api_sql
    assert "'BED-01','BED-02','BED-03','BED-04'" in api_sql

    pg_sql = expand_grafana_sql(sample_sql, for_grafana_api=False)
    assert "ts >= NOW() - INTERVAL '7 days'" in pg_sql
    assert "'BED-01','BED-02','BED-03','BED-04'" in pg_sql
