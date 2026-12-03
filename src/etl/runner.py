"""CLI entrypoint to execute Batch ETL Pandas, Data Quality Audit, and Star Schema load."""

from __future__ import annotations

import os
from pathlib import Path
import time

from dotenv import load_dotenv

from src.etl.pipeline import run_etl_from_env


def _load_local_env_defaults(project_root: Path | None = None) -> None:
    root = project_root if project_root is not None else Path(__file__).resolve().parents[2]
    for candidate in (root / ".env", root / ".env.example"):
        if candidate.exists():
            load_dotenv(candidate, override=False)


def main() -> None:
    """Run batch ETL from MySQL + MongoDB into PostgreSQL greenhouse_dw."""
    _load_local_env_defaults()
    started = time.monotonic()
    summary = run_etl_from_env()
    elapsed = time.monotonic() - started
    print(
        f"ETL COMPLETED in {elapsed:.2f}s | "
        f"dims={summary.dim_counts} | facts={summary.fact_counts} | "
        f"cleaned={summary.cleaned_rows_by_source} | quarantined={summary.quarantined_rows_by_source}",
        flush=True,
    )
    for row in summary.dq_audit_rows:
        print(
            f"DQ_AUDIT source={row.source} type={row.dirty_type} "
            f"injected={row.injected_count} detected={row.detected_count} "
            f"rate={row.detection_rate_pct:.2f}% strategy={row.remediation_strategy}",
            flush=True,
        )


if __name__ == "__main__":
    main()
