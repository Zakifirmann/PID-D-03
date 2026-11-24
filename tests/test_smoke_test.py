from pathlib import Path
import stat
import sys

import pytest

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
