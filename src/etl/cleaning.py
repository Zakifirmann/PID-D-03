"""Pandas batch Data Quality cleaning and Ground-Truth Manifest reconciliation."""

from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd

from src.etl.models import DIRTY_TYPES, REMEDIATION_STRATEGIES, DqAuditRow
from src.spark.processor import PHYSICAL_BOUNDS, PUMP_DOSE_BOUNDS, parse_timestamp_to_utc

_DEVICE_METRICS: Dict[str, Tuple[str, ...]] = {
    "nutrient": ("ph", "ec_ms_cm", "water_temp_c"),
    "climate": ("air_temp_c", "humidity_pct", "light_lux"),
    "pump": ("pump_on", "dose_ml"),
}

_NUMERIC_BOUNDS: Dict[str, Tuple[float, float]] = {
    **PHYSICAL_BOUNDS,
    "dose_ml": PUMP_DOSE_BOUNDS,
}

_CLEAN_COLUMNS: Tuple[str, ...] = (
    "device_id",
    "device_type",
    "zone_id",
    "normalized_ts_utc",
    "normalized_ts_iso",
    "hour",
    "ph",
    "ec_ms_cm",
    "water_temp_c",
    "air_temp_c",
    "humidity_pct",
    "light_lux",
    "pump_on",
    "dose_ml",
    "source",
)


def _format_utc_iso(ts_utc: datetime) -> str:
    if ts_utc.microsecond == 0:
        return ts_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    return ts_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _extract_numeric_or_flag(value: Any, metric: str) -> Tuple[Optional[float], bool]:
    """Return (float_or_none, is_out_of_range) for a raw numeric field."""
    if value is None:
        return None, False
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None, True
    fval = float(value)
    if math.isnan(fval) or math.isinf(fval):
        return None, True
    low, high = _NUMERIC_BOUNDS[metric]
    if fval < low or fval > high:
        return None, True
    return fval, False


def _impute_numeric_by_zone_hour(sub: pd.DataFrame, metric: str) -> pd.Series:
    """Impute partial nulls using local median per (zone_id, hour), with graceful fallbacks."""
    series = sub[metric]
    if not series.isna().any():
        return series
    local_med = sub.groupby(["zone_id", "hour"])[metric].transform("median")
    filled = series.fillna(local_med)
    if filled.isna().any():
        zone_med = sub.groupby("zone_id")[metric].transform("median")
        filled = filled.fillna(zone_med)
    if filled.isna().any():
        global_med = series.median()
        if not pd.isna(global_med):
            filled = filled.fillna(global_med)
    return filled


def clean_raw_readings(
    raw_docs: Sequence[Dict[str, Any]],
    source: str,
) -> Tuple[pd.DataFrame, Dict[str, int], int]:
    """Apply the 4 Dirty Data Injection policies via Pandas and return clean DataFrame + counts."""
    detected: Dict[str, int] = {dtype: 0 for dtype in DIRTY_TYPES}
    if not raw_docs:
        return pd.DataFrame(columns=list(_CLEAN_COLUMNS)), detected, 0

    rows: List[Dict[str, Any]] = []
    quarantined_structural = 0

    for doc in raw_docs:
        if not isinstance(doc, dict):
            quarantined_structural += 1
            continue

        device_id = doc.get("device_id")
        device_type = doc.get("device_type")
        zone_id = doc.get("zone_id")
        raw_data = doc.get("data")
        if (
            not isinstance(device_id, str)
            or device_type not in _DEVICE_METRICS
            or not isinstance(zone_id, str)
            or not isinstance(raw_data, dict)
        ):
            quarantined_structural += 1
            continue

        ts_utc, was_inconsistent = parse_timestamp_to_utc(doc.get("timestamp"))
        if was_inconsistent:
            detected["inconsistent_timestamp"] += 1
        if ts_utc is None:
            quarantined_structural += 1
            continue

        row_out_of_range = False
        parsed_metrics: Dict[str, Any] = {
            "ph": None,
            "ec_ms_cm": None,
            "water_temp_c": None,
            "air_temp_c": None,
            "humidity_pct": None,
            "light_lux": None,
            "pump_on": None,
            "dose_ml": None,
        }
        expected_metrics = _DEVICE_METRICS[device_type]
        for metric in expected_metrics:
            raw_val = raw_data.get(metric)
            if metric == "pump_on":
                if raw_val is None:
                    parsed_metrics["pump_on"] = None
                elif isinstance(raw_val, bool):
                    parsed_metrics["pump_on"] = raw_val
                else:
                    row_out_of_range = True
            else:
                fval, bad = _extract_numeric_or_flag(raw_val, metric)
                if bad:
                    row_out_of_range = True
                parsed_metrics[metric] = fval

        rows.append(
            {
                "device_id": device_id,
                "device_type": device_type,
                "zone_id": zone_id,
                "normalized_ts_utc": ts_utc,
                "normalized_ts_iso": _format_utc_iso(ts_utc),
                "hour": ts_utc.hour,
                **parsed_metrics,
                "_out_of_range": row_out_of_range,
                "source": source,
            }
        )

    if not rows:
        return pd.DataFrame(columns=list(_CLEAN_COLUMNS)), detected, quarantined_structural

    df = pd.DataFrame(rows)

    # Step 2: Deduplicate on (device_id, normalized_ts_utc, device_type), keeping first
    dup_mask = df.duplicated(subset=["device_id", "normalized_ts_iso", "device_type"], keep="first")
    detected["duplicate_message"] = int(dup_mask.sum())
    if detected["duplicate_message"] > 0:
        df = df.loc[~dup_mask].copy()

    # Step 3: Quarantine out-of-range rows BEFORE median calculation so medians stay unbiased
    oor_mask = df["_out_of_range"].astype(bool)
    detected["out_of_range"] = int(oor_mask.sum())
    quarantined_oor = detected["out_of_range"]
    if quarantined_oor > 0:
        df = df.loc[~oor_mask].copy()

    # Step 4: Detect nulls, quarantine all-null rows, impute partial nulls per (zone_id, hour)
    quarantined_all_null = 0
    if not df.empty:
        clean_parts: List[pd.DataFrame] = []
        for dtype, metrics in _DEVICE_METRICS.items():
            sub = df.loc[df["device_type"] == dtype].copy()
            if sub.empty:
                continue
            metric_cols = list(metrics)
            null_matrix = sub[metric_cols].isna()
            has_null = null_matrix.any(axis=1)
            all_null = null_matrix.all(axis=1)

            detected["null_value"] += int(has_null.sum())
            all_null_count = int(all_null.sum())
            quarantined_all_null += all_null_count
            if all_null_count > 0:
                sub = sub.loc[~all_null].copy()
            if sub.empty:
                continue

            for col in metric_cols:
                if col != "pump_on":
                    sub[col] = pd.to_numeric(sub[col], errors="coerce").astype("float64")
                    sub[col] = _impute_numeric_by_zone_hour(sub, col)

            if dtype == "pump":
                if sub["dose_ml"].isna().any():
                    sub["dose_ml"] = sub["dose_ml"].fillna(0.0)
                if sub["pump_on"].isna().any():
                    missing_pump = sub["pump_on"].isna()
                    sub.loc[missing_pump, "pump_on"] = sub.loc[missing_pump, "dose_ml"] > 0.0

            clean_parts.append(sub)

        if clean_parts:
            df = pd.concat(clean_parts, ignore_index=True)
            df = df.sort_values(
                ["normalized_ts_utc", "zone_id", "device_id"], kind="mergesort"
            ).reset_index(drop=True)
        else:
            df = pd.DataFrame(columns=list(_CLEAN_COLUMNS))

    df = df[list(_CLEAN_COLUMNS)].copy()
    total_quarantined = quarantined_structural + quarantined_oor + quarantined_all_null
    return df, detected, total_quarantined


def _resolve_audit_run_id(
    manifest_rows: Sequence[Dict[str, Any]],
    source: str,
) -> str:
    if source == "backfill":
        run_ids = {str(doc["run_id"]) for doc in manifest_rows if doc.get("run_id")}
        if len(run_ids) == 1:
            return next(iter(run_ids))[:64]
    return f"{source}-cumulative"[:64]


def reconcile_dq_audit(
    manifest_docs: Sequence[Dict[str, Any]],
    detected_counts: Dict[str, int],
    source: str,
    audited_at: Optional[datetime] = None,
    run_id_override: Optional[str] = None,
) -> List[DqAuditRow]:
    """Reconcile Ground-Truth Manifest counts against detected counts for a single source."""
    source_rows = [doc for doc in manifest_docs if doc.get("source") == source]
    injected_by_type: Dict[str, int] = {dtype: 0 for dtype in DIRTY_TYPES}
    for doc in source_rows:
        dtype = doc.get("dirty_type")
        if dtype in injected_by_type:
            injected_by_type[dtype] += int(doc.get("injected_count") or 0)

    resolved_run_id = (
        run_id_override[:64]
        if run_id_override is not None
        else _resolve_audit_run_id(source_rows, source)
    )
    audit_ts = (audited_at or datetime.now(timezone.utc)).astimezone(timezone.utc)

    results: List[DqAuditRow] = []
    for dtype in DIRTY_TYPES:
        injected = injected_by_type[dtype]
        detected = int(detected_counts.get(dtype, 0))
        rate = min(9999.99, round((detected / injected) * 100.0, 2)) if injected > 0 else 0.0
        results.append(
            DqAuditRow(
                run_id=resolved_run_id,
                source=source,
                dirty_type=dtype,
                injected_count=injected,
                detected_count=detected,
                remediation_strategy=REMEDIATION_STRATEGIES[dtype],
                detection_rate_pct=rate,
                audited_at=audit_ts,
            )
        )
    return results
