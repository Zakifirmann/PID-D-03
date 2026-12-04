"""End-to-end Pandas ETL, Data Quality Audit, and Star Schema orchestration functions."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, TypedDict

import pandas as pd

from src.etl.cleaning import clean_raw_readings, reconcile_dq_audit
from src.etl.models import DimensionKeys, DqAuditRow, EtlRunSummary, MasterCatalog, StarSchemaBundle
from src.etl.sources import extract_mongo_raw_by_source, load_master_catalog_from_mysql
from src.etl.transform import build_star_schema_bundle
from src.etl.warehouse import WarehouseLoader
from src.spark.dosing_rules import normalize_utc


class StagedEtlMeta(TypedDict):
    """XCom-serializable metadata returned by task_run_pandas_etl_and_dq_audit."""

    staging_path: str
    cleaned_rows_by_source: Dict[str, int]
    quarantined_rows_by_source: Dict[str, int]
    dq_audit_rows: int
    pending_watermarks: Dict[str, Dict[str, Optional[str]]]


@contextmanager
def _managed_loader(loader: Optional[WarehouseLoader]) -> Iterator[WarehouseLoader]:
    if loader is not None:
        yield loader
        return
    created = WarehouseLoader()
    try:
        yield created
    finally:
        created.close()


def _extract_pending_watermarks(
    raw_by_source: Dict[str, List[Dict[str, Any]]],
    manifest_by_source: Dict[str, List[Dict[str, Any]]],
) -> Dict[str, Dict[str, Optional[str]]]:
    pending: Dict[str, Dict[str, Optional[str]]] = {}
    for source in sorted(set(raw_by_source.keys()) | set(manifest_by_source.keys())):
        raw_docs = raw_by_source.get(source, [])
        manifest_docs = manifest_by_source.get(source, [])
        run_ids = sorted({str(doc["run_id"]) for doc in manifest_docs if doc.get("run_id")})
        last_run_id = run_ids[-1][:64] if run_ids else None
        ingested_ts = [
            normalize_utc(doc["ingested_at"])
            for doc in raw_docs
            if isinstance(doc.get("ingested_at"), datetime)
        ]
        last_ingested_at = max(ingested_ts).isoformat() if ingested_ts else None
        if last_run_id is not None or last_ingested_at is not None:
            pending[source] = {
                "last_run_id": last_run_id,
                "last_ingested_at": last_ingested_at,
            }
    return pending


def _clean_and_audit_sources(
    raw_by_source: Dict[str, List[Dict[str, Any]]],
    manifest_by_source: Dict[str, List[Dict[str, Any]]],
    release_inputs: bool = False,
    skip_audit_sources: Optional[Sequence[str]] = None,
    run_id_overrides: Optional[Dict[str, str]] = None,
) -> Tuple[pd.DataFrame, List[DqAuditRow], Dict[str, int], Dict[str, int]]:
    cleaned_frames: List[pd.DataFrame] = []
    cleaned_rows_by_source: Dict[str, int] = {}
    quarantined_rows_by_source: Dict[str, int] = {}
    audit_rows: List[DqAuditRow] = []
    audit_ts = datetime.now(timezone.utc)
    skipped_audit = set(skip_audit_sources or ())
    overrides = run_id_overrides or {}

    ordered_sources = sorted(set(raw_by_source.keys()) | set(manifest_by_source.keys()))
    for source in ordered_sources:
        raw_docs = raw_by_source.pop(source, []) if release_inputs else raw_by_source.get(source, [])
        manifest_docs = (
            manifest_by_source.pop(source, [])
            if release_inputs
            else manifest_by_source.get(source, [])
        )
        cleaned_df, detected, quarantined = clean_raw_readings(raw_docs, source=source)
        cleaned_rows_by_source[source] = len(cleaned_df)
        quarantined_rows_by_source[source] = quarantined
        if not cleaned_df.empty:
            cleaned_frames.append(cleaned_df)

        if source not in skipped_audit:
            audit_rows.extend(
                reconcile_dq_audit(
                    manifest_docs,
                    detected,
                    source=source,
                    audited_at=audit_ts,
                    run_id_override=overrides.get(source),
                )
            )

    combined_df = (
        pd.concat(cleaned_frames, ignore_index=True)
        if cleaned_frames
        else pd.DataFrame()
    )
    return combined_df, audit_rows, cleaned_rows_by_source, quarantined_rows_by_source


def _load_bundle_to_warehouse(
    bundle: StarSchemaBundle,
    catalog: MasterCatalog,
    dim_keys: DimensionKeys,
    loader: WarehouseLoader,
    audit_rows: Optional[Sequence[DqAuditRow]] = None,
) -> Dict[str, int]:
    return loader.load_star_schema_bundle(
        bundle,
        catalog=catalog,
        dim_keys=dim_keys,
        audit_rows=audit_rows,
    )


def _sweep_stale_staging_files(base_dir: Path, max_age_hours: float = 24.0) -> int:
    """Delete staged pickle files older than max_age_hours to prevent /tmp buildup."""
    cutoff = time.time() - (max_age_hours * 3600.0)
    removed = 0
    for candidate in base_dir.glob("*_cleaned.pkl"):
        try:
            if candidate.is_file() and candidate.stat().st_mtime < cutoff:
                candidate.unlink(missing_ok=True)
                removed += 1
        except OSError:
            continue
    return removed


def task_sync_master_dimensions(
    catalog: Optional[MasterCatalog] = None,
    loader: Optional[WarehouseLoader] = None,
) -> Dict[str, int]:
    """Task 1: Sync MySQL Crop, Zone, and Device master dimensions into PostgreSQL."""
    resolved_catalog = catalog if catalog is not None else load_master_catalog_from_mysql()
    with _managed_loader(loader) as active_loader:
        dim_keys = active_loader.sync_master_dimensions(resolved_catalog)
    return {
        "dim_crop": len(dim_keys.crops),
        "dim_zone": len(dim_keys.zones),
        "dim_device": len(dim_keys.devices),
    }


def task_run_pandas_etl_and_dq_audit(
    run_key: str = "manual",
    sources: Sequence[str] = ("backfill", "live"),
    staging_dir: Optional[Path] = None,
    raw_by_source: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    manifest_by_source: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    loader: Optional[WarehouseLoader] = None,
) -> StagedEtlMeta:
    """Task 2: Clean raw MongoDB readings per source, write dq_audit_summary, stage DataFrame."""
    release_inputs = raw_by_source is None and manifest_by_source is None
    watermarks: Dict[str, Tuple[Optional[str], Optional[datetime]]] = {}
    skip_audit_sources: List[str] = []
    run_id_overrides: Dict[str, str] = {}
    safe_key = re.sub(r"[^A-Za-z0-9._-]+", "_", run_key or "manual")[:80]

    with _managed_loader(loader) as active_loader:
        if raw_by_source is None or manifest_by_source is None:
            if hasattr(active_loader, "get_etl_watermark"):
                for src in sources:
                    wm = active_loader.get_etl_watermark(src)
                    if wm is not None:
                        watermarks[src] = wm
            extracted_raw, extracted_manifest = extract_mongo_raw_by_source(
                sources=sources,
                watermarks=watermarks or None,
            )
            raw_map = raw_by_source if raw_by_source is not None else extracted_raw
            manifest_map = (
                manifest_by_source if manifest_by_source is not None else extracted_manifest
            )
            skip_audit_sources = [
                src
                for src in sources
                if src in watermarks and not raw_map.get(src) and not manifest_map.get(src)
            ]
            if "live" in watermarks and watermarks["live"][1] is not None:
                run_id_overrides["live"] = f"live-{safe_key}"[:64]
        else:
            raw_map = raw_by_source
            manifest_map = manifest_by_source

        pending_watermarks = _extract_pending_watermarks(raw_map, manifest_map)
        combined_df, audit_rows, cleaned_by_source, quarantined_by_source = _clean_and_audit_sources(
            raw_map,
            manifest_map,
            release_inputs=release_inputs,
            skip_audit_sources=skip_audit_sources,
            run_id_overrides=run_id_overrides,
        )
        audit_count = active_loader.upsert_dq_audit_summary(audit_rows)

    base_dir = Path(staging_dir) if staging_dir is not None else Path(
        os.getenv("ETL_STAGING_DIR", "/tmp/greenhouse_etl")
    )
    base_dir.mkdir(parents=True, exist_ok=True)
    _sweep_stale_staging_files(base_dir)
    staging_path = base_dir / f"{safe_key}_cleaned.pkl"
    combined_df.to_pickle(staging_path)

    return {
        "staging_path": str(staging_path),
        "cleaned_rows_by_source": cleaned_by_source,
        "quarantined_rows_by_source": quarantined_by_source,
        "dq_audit_rows": audit_count,
        "pending_watermarks": pending_watermarks,
    }


def task_load_star_schema_facts(
    staging_path: str,
    cooldown_minutes: Optional[int] = None,
    catalog: Optional[MasterCatalog] = None,
    loader: Optional[WarehouseLoader] = None,
    pending_watermarks: Optional[Dict[str, Dict[str, Optional[str]]]] = None,
    min_samples: Optional[int] = None,
) -> Dict[str, int]:
    """Task 3: Evaluate shared rules and load Star Schema facts idempotently from staged data."""
    staged_file = Path(staging_path)
    combined_df = pd.read_pickle(staged_file)
    resolved_catalog = catalog if catalog is not None else load_master_catalog_from_mysql()
    resolved_cooldown = (
        cooldown_minutes
        if cooldown_minutes is not None
        else int(os.getenv("COOLDOWN_MINUTES", "15"))
    )
    resolved_min_samples = (
        min_samples
        if min_samples is not None
        else int(os.getenv("DOSING_MIN_SAMPLES", "1"))
    )
    bundle = build_star_schema_bundle(
        combined_df,
        catalog=resolved_catalog,
        cooldown_minutes=resolved_cooldown,
        min_samples=resolved_min_samples,
    )
    with _managed_loader(loader) as active_loader:
        dim_keys = (
            active_loader.fetch_dimension_keys()
            if hasattr(active_loader, "fetch_dimension_keys")
            else None
        )
        if (
            dim_keys is None
            or not dim_keys.crops
            or not dim_keys.zones
            or not dim_keys.devices
        ):
            dim_keys = active_loader.sync_master_dimensions(resolved_catalog)
        counts = _load_bundle_to_warehouse(bundle, resolved_catalog, dim_keys, active_loader)
        if pending_watermarks and hasattr(active_loader, "upsert_etl_watermark"):
            for source, wm_meta in pending_watermarks.items():
                last_run_id = wm_meta.get("last_run_id")
                raw_ts = wm_meta.get("last_ingested_at")
                last_ingested_at = (
                    datetime.fromisoformat(raw_ts) if raw_ts is not None else None
                )
                if last_run_id is not None or last_ingested_at is not None:
                    active_loader.upsert_etl_watermark(
                        source,
                        last_run_id=last_run_id,
                        last_ingested_at=last_ingested_at,
                    )
        if hasattr(active_loader, "prune_realtime_tables"):
            retention_hours = int(os.getenv("RT_RETENTION_HOURS", "48"))
            active_loader.prune_realtime_tables(retention_hours=retention_hours)
    # Remove staged file only after warehouse commit succeeds so Airflow task retries still find it.
    staged_file.unlink(missing_ok=True)
    return counts


def run_etl_pipeline(
    raw_by_source: Dict[str, List[Dict[str, Any]]],
    manifest_by_source: Dict[str, List[Dict[str, Any]]],
    catalog: MasterCatalog,
    loader: WarehouseLoader,
    cooldown_minutes: int = 15,
    min_samples: int = 1,
) -> EtlRunSummary:
    """Execute full idempotent ETL: sync dimensions, clean & audit per source, load Star Schema."""
    dim_keys = loader.sync_master_dimensions(catalog)
    combined_df, audit_rows, cleaned_rows_by_source, quarantined_rows_by_source = (
        _clean_and_audit_sources(raw_by_source, manifest_by_source)
    )

    bundle = build_star_schema_bundle(
        combined_df,
        catalog=catalog,
        cooldown_minutes=cooldown_minutes,
        min_samples=min_samples,
    )
    loaded_counts = _load_bundle_to_warehouse(
        bundle,
        catalog,
        dim_keys,
        loader,
        audit_rows=audit_rows,
    )

    return EtlRunSummary(
        dim_counts={
            "dim_crop": len(dim_keys.crops),
            "dim_zone": len(dim_keys.zones),
            "dim_device": len(dim_keys.devices),
            "dim_time": loaded_counts["dim_time"],
        },
        fact_counts={
            "fact_zone_hourly": loaded_counts["fact_zone_hourly"],
            "fact_alert": loaded_counts["fact_alert"],
            "fact_recommendation": loaded_counts["fact_recommendation"],
        },
        dq_audit_rows=audit_rows,
        cleaned_rows_by_source=cleaned_rows_by_source,
        quarantined_rows_by_source=quarantined_rows_by_source,
    )


def run_etl_from_env(sources: Sequence[str] = ("backfill", "live")) -> EtlRunSummary:
    """Load MySQL master data and MongoDB raw collections, run ETL, and load greenhouse_dw."""
    cooldown_minutes = int(os.getenv("COOLDOWN_MINUTES", "15"))
    min_samples = int(os.getenv("DOSING_MIN_SAMPLES", "1"))
    catalog = load_master_catalog_from_mysql()
    raw_by_source, manifest_by_source = extract_mongo_raw_by_source(sources=sources)
    with _managed_loader(None) as loader:
        return run_etl_pipeline(
            raw_by_source=raw_by_source,
            manifest_by_source=manifest_by_source,
            catalog=catalog,
            loader=loader,
            cooldown_minutes=cooldown_minutes,
            min_samples=min_samples,
        )
