from pathlib import Path
import re
import subprocess
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from tests.test_grafana_dashboards import AVOID_TERMS


def _assert_no_avoided_terms(text: str, source_name: str) -> None:
    lowered = text.lower()
    for avoided in AVOID_TERMS:
        assert not re.search(rf"\b{re.escape(avoided)}\b", lowered), (
            f"{source_name} contains avoided glossary term {avoided!r}"
        )


def test_project_readme_covers_setup_ports_testing_tuning_and_glossary() -> None:
    readme = PROJECT_ROOT / "README.md"
    assert readme.exists(), "Tugas-akhir/repo/PID-D-03/README.md must exist"
    content = readme.read_text(encoding="utf-8")

    required_tokens = (
        "PID-D-03",
        "Kelas D",
        "cp .env.example .env",
        "docker compose down -v",
        "docker compose up --build",
        "3000",
        "changeme_grafana",
        "8080",
        "changeme_airflow",
        ".venv/bin/pytest tests/ -v",
        "./scripts/smoke_test.sh",
        "--clean-run",
        "SIM_DIRTY_RATE",
        "COOLDOWN_MINUTES",
        "slides.pdf",
        "video-demo",
        "refleksi/",
    )
    for token in required_tokens:
        assert token in content, f"README.md missing required token {token!r}"

    _assert_no_avoided_terms(content, "README.md")


def test_laporan_covers_seven_mandatory_sections_actual_data_and_glossary() -> None:
    laporan = PROJECT_ROOT / "laporan.md"
    assert laporan.exists(), "Tugas-akhir/repo/PID-D-03/laporan.md must exist"
    content = laporan.read_text(encoding="utf-8")

    expected_devices = [
        f"BED-0{bed}-{suffix}"
        for bed in (1, 2, 3, 4)
        for suffix in ("NUT-1", "NUT-2", "CLM-1", "CLM-2", "PUMP-1")
    ]
    required_tokens = (
        "PID-D-03",
        "Kelas D",
        "Mosquitto",
        "Kafka",
        "Spark",
        "MongoDB",
        "MySQL",
        "Airflow",
        "PostgreSQL",
        "Grafana",
        "Simulator",
        "device_id",
        "device_type",
        "zone_id",
        "timestamp",
        "data",
        "dim_crop",
        "dim_zone",
        "dim_device",
        "dim_time",
        "fact_zone_hourly",
        "fact_alert",
        "fact_recommendation",
        "dq_audit_summary",
        "injected_count",
        "detected_count",
        "inconsistent_timestamp",
        "out_of_range",
        "null_value",
        "duplicate_message",
        "backfill",
        "live",
        "Dosing Recommendation",
        "Cooldown",
        "ph_down",
        "ph_up",
        "add_nutrient",
        "add_water",
        "rt_recommendations",
        "rt_recommendation_cooldown",
        "greenhouse.recommendations",
        "REC-BED-",
        "BED-04",
        "BED-01",
        "1 pesan/detik",
        "1 pesan/menit",
        "AI generatif",
        "Antigravity",
        "Gemini",
        "grilling",
        "TDD",
        "Temuan 1",
        "Temuan 2",
        "Temuan 3",
        *expected_devices,
    )
    for token in required_tokens:
        assert token in content, f"laporan.md missing required token {token!r}"

    assert "Out-of-Range Duration" in content
    assert "light_lux" in content
    _assert_no_avoided_terms(content, "laporan.md")


def test_repo_hygiene_tracks_no_secrets_envs_venvs_or_db_volumes_and_enforces_lf() -> None:
    tracked_raw = subprocess.check_output(
        ["git", "-C", str(PROJECT_ROOT), "ls-files"],
        text=True,
    )
    tracked_files = [line.strip() for line in tracked_raw.splitlines() if line.strip()]

    assert ".gitattributes" in tracked_files
    gitattributes = (PROJECT_ROOT / ".gitattributes").read_text(encoding="utf-8")
    assert "*.sh text eol=lf" in gitattributes

    forbidden_prefixes = (".venv/", "venv/", "data/", "logs/", "checkpoints/", ".pytest_cache/")
    forbidden_suffixes = (".db", ".sqlite", ".sqlite3", ".log", ".pyc")
    for rel_path in tracked_files:
        assert rel_path != ".env", ".env must never be tracked in Git"
        assert not rel_path.startswith(forbidden_prefixes), f"Forbidden tracked path: {rel_path}"
        assert not rel_path.endswith(forbidden_suffixes), f"Forbidden tracked artifact: {rel_path}"
        if rel_path.endswith(".sh"):
            raw_bytes = (PROJECT_ROOT / rel_path).read_bytes()
            assert b"\r\n" not in raw_bytes, f"Shell script {rel_path} must use LF line endings"


def test_pid_d_03_identity_and_w6_submission_placeholders() -> None:
    tracked_raw = subprocess.check_output(
        ["git", "-C", str(PROJECT_ROOT), "ls-files"],
        text=True,
    )
    tracked_files = [line.strip() for line in tracked_raw.splitlines() if line.strip()]

    env_example = (PROJECT_ROOT / ".env.example").read_text(encoding="utf-8")
    assert "GROUP_ID=PID-D-03" in env_example

    legacy_group_pattern = re.compile(r"pid-c-(?:xx|03)", re.IGNORECASE)
    for rel_path in tracked_files:
        if not rel_path.endswith((".md", ".example", ".py", ".sh", ".yml", ".yaml", ".json", ".sql", ".link")):
            continue
        path = PROJECT_ROOT / rel_path
        if path.exists():
            assert not legacy_group_pattern.search(path.read_text(encoding="utf-8", errors="ignore")), (
                f"Legacy group identifier found in {path}"
            )

    assert (PROJECT_ROOT / "slides.pdf").is_file()
    video_link = PROJECT_ROOT / "video-demo.link"
    video_mp4 = PROJECT_ROOT / "video-demo.mp4"
    assert video_link.is_file() or video_mp4.is_file(), "video-demo.link or video-demo.mp4 must exist"
    if video_link.is_file():
        _assert_no_avoided_terms(video_link.read_text(encoding="utf-8"), "video-demo.link")

    reflection_files = sorted((PROJECT_ROOT / "refleksi").glob("*.md"))
    assert reflection_files, "At least one reflection markdown file must exist in refleksi/"
    for refl_path in reflection_files:
        _assert_no_avoided_terms(refl_path.read_text(encoding="utf-8"), f"refleksi/{refl_path.name}")


def test_github_actions_ci_workflow_runs_offline_pytest() -> None:
    import yaml

    ci_path = PROJECT_ROOT / ".github" / "workflows" / "ci.yml"
    assert ci_path.is_file(), ".github/workflows/ci.yml must exist"
    workflow = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    steps = workflow["jobs"]["offline-tests"]["steps"]
    run_cmds = "\n".join(str(step.get("run", "")) for step in steps)
    assert 'pytest -m "not integration"' in run_cmds
