"""End-to-end Pandas ETL, Data Quality Audit, and Star Schema orchestration functions."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
import re
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, TypedDict

import pandas as pd

from src.etl.cleaning import clean_raw_readings, reconcile_dq_audit
from src.etl.models import DimensionKeys, DqAuditRow, EtlRunSummary, MasterCatalog, StarSchemaBundle
from src.etl.sources import extract_mongo_raw_by_source, load_master_catalog_from_mysql
from src.etl.transform import build_star_schema_bundle
from src.etl.warehouse import WarehouseLoader


class StagedEtlMeta(TypedDict):
    """XCom-serializable metadata returned by task_run_pandas_etl_and_dq_audit."""

    staging_path: str
    cleaned_rows_by_source: Dict[str, int]
    quarantined_rows_by_source: Dict[str, int]
    dq_audit_rows: int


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


def _clean_and_audit_sources(
    raw_by_source: Dict[str, List[Dict[str, Any]]],
    manifest_by_source: Dict[str, List[Dict[str, Any]]],
    release_inputs: bool = False,
) -> Tuple[pd.DataFrame, List[DqAuditRow], Dict[str, int], Dict[str, int]]:
    cleaned_frames: List[pd.DataFrame] = []
    cleaned_rows_by_source: Dict[str, int] = {}
    quarantined_rows_by_source: Dict[str, int] = {}
    audit_rows: List[DqAuditRow] = []
    audit_ts = datetime.now(timezone.utc)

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

        audit_rows.extend(
            reconcile_dq_audit(
                manifest_docs,
                detected,
                source=source,
                audited_at=audit_ts,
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
) -> Dict[str, int]:
    dim_time_count = loader.upsert_dim_time(bundle.dim_time_rows)
    hourly_count = loader.upsert_fact_zone_hourly(bundle.hourly_facts, dim_keys.zones)
    alert_count = loader.upsert_fact_alerts(bundle.alerts, dim_keys=dim_keys)
    rec_count = loader.upsert_fact_recommendations(
        bundle.recommendations,
        dim_keys=dim_keys,
        zone_to_crop_code=catalog.zone_to_crop_code(),
    )
    return {
        "dim_time": dim_time_count,
        "fact_zone_hourly": hourly_count,
        "fact_alert": alert_count,
        "fact_recommendation": rec_count,
    }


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
    if raw_by_source is None or manifest_by_source is None:
        extracted_raw, extracted_manifest = extract_mongo_raw_by_source(sources=sources)
        raw_map = raw_by_source if raw_by_source is not None else extracted_raw
        manifest_map = manifest_by_source if manifest_by_source is not None else extracted_manifest
    else:
        raw_map = raw_by_source
        manifest_map = manifest_by_source

    combined_df, audit_rows, cleaned_by_source, quarantined_by_source = _clean_and_audit_sources(
        raw_map, manifest_map, release_inputs=release_inputs
    )

    with _managed_loader(loader) as active_loader:
        audit_count = active_loader.upsert_dq_audit_summary(audit_rows)

    base_dir = Path(staging_dir) if staging_dir is not None else Path(
        os.getenv("ETL_STAGING_DIR", "/tmp/greenhouse_etl")
    )
    base_dir.mkdir(parents=True, exist_ok=True)
    safe_key = re.sub(r"[^A-Za-z0-9._-]+", "_", run_key or "manual")[:80]
    staging_path = base_dir / f"{safe_key}_cleaned.pkl"
    combined_df.to_pickle(staging_path)

    return {
        "staging_path": str(staging_path),
        "cleaned_rows_by_source": cleaned_by_source,
        "quarantined_rows_by_source": quarantined_by_source,
        "dq_audit_rows": audit_count,
    }


def task_load_star_schema_facts(
    staging_path: str,
    cooldown_minutes: Optional[int] = None,
    catalog: Optional[MasterCatalog] = None,
    loader: Optional[WarehouseLoader] = None,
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
    bundle = build_star_schema_bundle(
        combined_df,
        catalog=resolved_catalog,
        cooldown_minutes=resolved_cooldown,
    )
    with _managed_loader(loader) as active_loader:
        dim_keys = active_loader.sync_master_dimensions(resolved_catalog)
        counts = _load_bundle_to_warehouse(bundle, resolved_catalog, dim_keys, active_loader)
    # Remove staged file only after warehouse commit succeeds so Airflow task retries still find it.
    staged_file.unlink(missing_ok=True)
    return counts


def run_etl_pipeline(
    raw_by_source: Dict[str, List[Dict[str, Any]]],
    manifest_by_source: Dict[str, List[Dict[str, Any]]],
    catalog: MasterCatalog,
    loader: WarehouseLoader,
    cooldown_minutes: int = 15,
) -> EtlRunSummary:
    """Execute full idempotent ETL: sync dimensions, clean & audit per source, load Star Schema."""
    dim_keys = loader.sync_master_dimensions(catalog)
    combined_df, audit_rows, cleaned_rows_by_source, quarantined_rows_by_source = (
        _clean_and_audit_sources(raw_by_source, manifest_by_source)
    )
    loader.upsert_dq_audit_summary(audit_rows)

    bundle = build_star_schema_bundle(
        combined_df,
        catalog=catalog,
        cooldown_minutes=cooldown_minutes,
    )
    loaded_counts = _load_bundle_to_warehouse(bundle, catalog, dim_keys, loader)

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
    catalog = load_master_catalog_from_mysql()
    raw_by_source, manifest_by_source = extract_mongo_raw_by_source(sources=sources)
    with _managed_loader(None) as loader:
        return run_etl_pipeline(
            raw_by_source=raw_by_source,
            manifest_by_source=manifest_by_source,
            catalog=catalog,
            loader=loader,
            cooldown_minutes=cooldown_minutes,
        )
