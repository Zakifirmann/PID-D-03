from datetime import datetime, timedelta, timezone
from pathlib import Path
import stat
import sys

import pytest
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def test_parse_mem_to_mib_handles_docker_units_and_usage_limit_pairs() -> None:
    from src.testing.smoke_test import parse_mem_to_mib

    assert parse_mem_to_mib("53.83MiB / 256MiB") == pytest.approx(53.83)
    assert parse_mem_to_mib("1.25GiB") == pytest.approx(1280.0)
    assert parse_mem_to_mib("512KiB") == pytest.approx(0.5)
    assert parse_mem_to_mib("1048576B") == pytest.approx(1.0)
    assert parse_mem_to_mib("256MB / 1GB") == pytest.approx(256.0 / (1.024 * 1.024), rel=1e-3)


def test_parse_kafka_offsets_total_sums_all_partitions() -> None:
    from src.testing.smoke_test import parse_kafka_offsets_total

    raw = (
        "greenhouse.recommendations:0:3\n"
        "greenhouse.recommendations:1:2\n"
        "greenhouse.recommendations:2:0\n"
    )
    assert parse_kafka_offsets_total(raw) == 5
    assert parse_kafka_offsets_total("") == 0


def test_evaluate_ram_budget_enforces_limit_and_zero_oom_kills() -> None:
    from src.testing.smoke_test import ContainerMemStat, evaluate_ram_budget

    healthy = [
        ContainerMemStat("pid-spark-streaming", 820.0, 1280.0, False, "running"),
        ContainerMemStat("pid-kafka", 530.0, 768.0, False, "healthy"),
        ContainerMemStat("pid-airflow", 320.0, 1280.0, False, "healthy"),
        ContainerMemStat("pid-grafana", 55.0, 256.0, False, "healthy"),
    ]
    report_ok = evaluate_ram_budget(healthy, max_total_gib=5.0)
    assert report_ok.within_budget is True
    assert report_ok.oom_containers == ()
    assert report_ok.total_mib == pytest.approx(1725.0)
    assert report_ok.total_gib == pytest.approx(1725.0 / 1024.0)

    oom = healthy + [ContainerMemStat("pid-bad", 100.0, 128.0, True, "running")]
    report_oom = evaluate_ram_budget(oom, max_total_gib=5.0)
    assert report_oom.within_budget is False
    assert report_oom.oom_containers == ("pid-bad",)

    over_budget = [ContainerMemStat("pid-huge", 5200.0, 6144.0, False, "running")]
    report_over = evaluate_ram_budget(over_budget, max_total_gib=5.0)
    assert report_over.within_budget is False


def test_smoke_test_script_and_tests_readme_exist_with_lf_and_executable_mode() -> None:
    script = PROJECT_ROOT / "scripts" / "smoke_test.sh"
    readme = PROJECT_ROOT / "tests" / "README.md"

    assert script.exists(), "scripts/smoke_test.sh must exist"
    assert readme.exists(), "tests/README.md must exist"

    raw_bytes = script.read_bytes()
    assert b"\r\n" not in raw_bytes, "scripts/smoke_test.sh must use LF line endings"
    mode = script.stat().st_mode
    assert mode & stat.S_IXUSR, "scripts/smoke_test.sh must be executable"

    script_text = raw_bytes.decode("utf-8")
    assert "docker compose down -v" in script_text
    assert "src.testing.smoke_test" in script_text

    readme_text = readme.read_text(encoding="utf-8")
    assert "Seam 1" in readme_text
    assert "Seam 2" in readme_text
    assert "Seam 3" in readme_text
    assert "smoke_test.sh" in readme_text


def test_verify_recommendation_traceability_and_cooldown_detects_valid_and_violated_sequences() -> None:
    from src.testing.smoke_test import verify_recommendation_traceability_and_cooldown

    t0 = datetime(2026, 11, 24, 14, 0, 0, tzinfo=timezone.utc)
    rec_1 = (
        "REC-BED-01-ph_down-20261124T140000Z",
        "BED-01",
        "BED-01-PUMP-1",
        "ph_down",
        "ph",
        6.72,
        5.5,
        6.5,
        120,
        t0 - timedelta(minutes=10),
        t0,
        11.0,
        t0 + timedelta(minutes=15),
        t0,
    )
    t1 = t0 + timedelta(minutes=16)
    rec_2 = (
        "REC-BED-01-ph_down-20261124T141600Z",
        "BED-01",
        "BED-01-PUMP-1",
        "ph_down",
        "ph",
        6.80,
        5.5,
        6.5,
        120,
        t1 - timedelta(minutes=10),
        t1,
        15.0,
        t1 + timedelta(minutes=15),
        t1,
    )
    cooldowns = [("BED-01", "ph_down", t1 + timedelta(minutes=15))]

    ok, detail = verify_recommendation_traceability_and_cooldown([rec_1, rec_2], cooldowns)
    assert ok is True, detail

    # Cooldown violated: second recommendation emitted before first cooldown_until
    t_early = t0 + timedelta(minutes=5)
    rec_early = (
        "REC-BED-01-ph_down-20261124T140500Z",
        "BED-01",
        "BED-01-PUMP-1",
        "ph_down",
        "ph",
        6.75,
        5.5,
        6.5,
        100,
        t_early - timedelta(minutes=10),
        t_early,
        12.5,
        t_early + timedelta(minutes=15),
        t_early,
    )
    ok_early, _ = verify_recommendation_traceability_and_cooldown(
        [rec_1, rec_early],
        [("BED-01", "ph_down", t_early + timedelta(minutes=15))],
    )
    assert ok_early is False

    # Missing field / invalid sample_count / invalid dose / bad window ordering
    bad_variants = [
        (*rec_1[:5], None, *rec_1[6:]),
        (*rec_1[:8], 0, *rec_1[9:]),
        (*rec_1[:11], 0.0, *rec_1[12:]),
        (*rec_1[:9], t0, t0, *rec_1[11:]),
        (*rec_1[:12], t0, rec_1[13]),
    ]
    for bad_row in bad_variants:
        ok_bad, _ = verify_recommendation_traceability_and_cooldown([bad_row], cooldowns)
        assert ok_bad is False

    # Missing or stale rt_recommendation_cooldown entry
    ok_missing_cd, _ = verify_recommendation_traceability_and_cooldown([rec_1, rec_2], [])
    assert ok_missing_cd is False
    ok_stale_cd, _ = verify_recommendation_traceability_and_cooldown(
        [rec_1, rec_2],
        [("BED-01", "ph_down", t0 + timedelta(minutes=15))],
    )
    assert ok_stale_cd is False


def test_verify_dq_audit_reconciliation_handles_multi_run_history_and_both_sources() -> None:
    from src.etl.models import DIRTY_TYPES
    from src.testing.smoke_test import verify_dq_audit_reconciliation

    t_old = datetime(2026, 11, 24, 13, 0, 0, tzinfo=timezone.utc)
    t_new = datetime(2026, 11, 24, 14, 0, 0, tzinfo=timezone.utc)
    rows = []
    # Older partial/imperfect run should be superseded by latest audited_at per (source, dirty_type)
    for dt in DIRTY_TYPES:
        rows.append(("backfill", dt, 100, 95, 95.0, t_old))
        rows.append(("backfill", dt, 2000, 2000, 100.0, t_new))
        rows.append(("live", dt, 10, 10, 100.0, t_new))

    ok, detail = verify_dq_audit_reconciliation(rows)
    assert ok is True, detail

    # Mismatch on latest backfill fails
    bad_backfill = [
        ("backfill", dt, 2000, 1999 if dt == "null_value" else 2000, 99.95 if dt == "null_value" else 100.0, t_new)
        for dt in DIRTY_TYPES
    ] + [("live", dt, 10, 10, 100.0, t_new) for dt in DIRTY_TYPES]
    ok_bf, _ = verify_dq_audit_reconciliation(bad_backfill)
    assert ok_bf is False

    # Missing live type, zero total live, or zero detected for an injected live type fails
    missing_live = [
        ("backfill", dt, 2000, 2000, 100.0, t_new) for dt in DIRTY_TYPES
    ] + [("live", dt, 10, 10, 100.0, t_new) for dt in DIRTY_TYPES[:-1]]
    ok_missing, _ = verify_dq_audit_reconciliation(missing_live)
    assert ok_missing is False

    zero_live = [
        ("backfill", dt, 2000, 2000, 100.0, t_new) for dt in DIRTY_TYPES
    ] + [("live", dt, 0, 0, 0.0, t_new) for dt in DIRTY_TYPES]
    ok_zero, _ = verify_dq_audit_reconciliation(zero_live)
    assert ok_zero is False

    zero_one_live_type = [
        ("backfill", dt, 2000, 2000, 100.0, t_new) for dt in DIRTY_TYPES
    ] + [("live", dt, 10, 0 if dt == "null_value" else 10, 0.0 if dt == "null_value" else 100.0, t_new) for dt in DIRTY_TYPES]
    ok_one_zero, _ = verify_dq_audit_reconciliation(zero_one_live_type)
    assert ok_one_zero is False


def test_docker_compose_full_stack_adheres_to_adr0001_and_grafana_memory_tuning() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services", {})
    assert services, "docker-compose.yml must define services"

    forbidden = {
        "phpmyadmin",
        "mongo-express",
        "kafka-ui",
        "ksqldb",
        "zookeeper",
        "redis",
        "celery",
        "flask",
    }
    assert forbidden.isdisjoint(services.keys())
    for name, svc in services.items():
        assert "mem_limit" in svc, f"Service {name} missing mem_limit"

    gf = services["grafana"]
    assert gf["mem_limit"] == "256m"
    gf_env = gf.get("environment", {})
    assert gf_env.get("GOMEMLIMIT") == "192MiB"
    assert gf_env.get("GF_ANALYTICS_REPORTING_ENABLED") == "false"
    assert gf_env.get("GF_ANALYTICS_CHECK_FOR_UPDATES") == "false"
    assert gf_env.get("GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES") == "false"
