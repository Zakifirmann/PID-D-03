"""End-to-end Pandas ETL, Data Quality Audit, and Star Schema orchestration functions."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd

from src.etl.cleaning import clean_raw_readings, reconcile_dq_audit
from src.etl.models import DqAuditRow, EtlRunSummary, MasterCatalog
from src.etl.transform import build_star_schema_bundle
from src.etl.warehouse import (
    WarehouseLoader,
    extract_mongo_raw_by_source,
    load_master_catalog_from_mysql,
)


def run_etl_pipeline(
    raw_by_source: Dict[str, List[Dict[str, Any]]],
    manifest_by_source: Dict[str, List[Dict[str, Any]]],
    catalog: MasterCatalog,
    loader: WarehouseLoader,
    cooldown_minutes: int = 15,
    run_id_overrides: Optional[Dict[str, str]] = None,
) -> EtlRunSummary:
    """Execute full idempotent ETL: sync dimensions, clean & audit per source, load Star Schema."""
    dim_keys = loader.sync_master_dimensions(catalog)

    cleaned_frames: List[pd.DataFrame] = []
    cleaned_rows_by_source: Dict[str, int] = {}
    quarantined_rows_by_source: Dict[str, int] = {}
    audit_rows: List[DqAuditRow] = []
    audit_ts = datetime.now(timezone.utc)

    ordered_sources = sorted(set(raw_by_source.keys()) | set(manifest_by_source.keys()))
    for source in ordered_sources:
        raw_docs = raw_by_source.get(source, [])
        manifest_docs = manifest_by_source.get(source, [])
        cleaned_df, detected, quarantined = clean_raw_readings(raw_docs, source=source)
        cleaned_rows_by_source[source] = len(cleaned_df)
        quarantined_rows_by_source[source] = quarantined
        if not cleaned_df.empty:
            cleaned_frames.append(cleaned_df)

        override_id = run_id_overrides.get(source) if run_id_overrides else None
        audit_rows.extend(
            reconcile_dq_audit(
                manifest_docs,
                detected,
                source=source,
                run_id=override_id,
                audited_at=audit_ts,
            )
        )

    loader.upsert_dq_audit_summary(audit_rows)

    combined_df = (
        pd.concat(cleaned_frames, ignore_index=True)
        if cleaned_frames
        else pd.DataFrame()
    )
    bundle = build_star_schema_bundle(
        combined_df,
        catalog=catalog,
        cooldown_minutes=cooldown_minutes,
    )

    dim_time_count = loader.upsert_dim_time(bundle.dim_time_rows)
    hourly_count = loader.upsert_fact_zone_hourly(bundle.hourly_facts, dim_keys["zones"])
    alert_count = loader.upsert_fact_alerts(
        bundle.alerts,
        zone_keys=dim_keys["zones"],
        crop_keys=dim_keys["crops"],
        device_keys=dim_keys["devices"],
    )
    rec_count = loader.upsert_fact_recommendations(
        bundle.recommendations,
        zone_keys=dim_keys["zones"],
        crop_keys=dim_keys["crops"],
        device_keys=dim_keys["devices"],
        zone_to_crop_code=catalog.zone_to_crop_code(),
    )

    return EtlRunSummary(
        dim_counts={
            "dim_crop": len(dim_keys["crops"]),
            "dim_zone": len(dim_keys["zones"]),
            "dim_device": len(dim_keys["devices"]),
            "dim_time": dim_time_count,
        },
        fact_counts={
            "fact_zone_hourly": hourly_count,
            "fact_alert": alert_count,
            "fact_recommendation": rec_count,
        },
        dq_audit_rows=audit_rows,
        cleaned_rows_by_source=cleaned_rows_by_source,
        quarantined_rows_by_source=quarantined_rows_by_source,
    )


def sync_master_dimensions_from_env() -> Dict[str, Dict[str, int]]:
    """Sync MySQL greenhouse_master dimensions into PostgreSQL greenhouse_dw."""
    catalog = load_master_catalog_from_mysql()
    loader = WarehouseLoader()
    try:
        return loader.sync_master_dimensions(catalog)
    finally:
        loader.close()


def run_etl_from_env(sources: Sequence[str] = ("backfill", "live")) -> EtlRunSummary:
    """Load MySQL master data and MongoDB raw collections, run ETL, and load greenhouse_dw."""
    cooldown_minutes = int(os.getenv("COOLDOWN_MINUTES", "15"))
    catalog = load_master_catalog_from_mysql()
    raw_by_source, manifest_by_source = extract_mongo_raw_by_source(sources=sources)
    loader = WarehouseLoader()
    try:
        return run_etl_pipeline(
            raw_by_source=raw_by_source,
            manifest_by_source=manifest_by_source,
            catalog=catalog,
            loader=loader,
            cooldown_minutes=cooldown_minutes,
        )
    finally:
        loader.close()
