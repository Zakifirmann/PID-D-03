"""Batch Star Schema transformations and shared rule engine evaluation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pandas as pd

from src.etl.models import HourlyZoneFact, MasterCatalog, StarSchemaBundle
from src.spark.dosing_rules import (
    DosingRecommendation,
    InMemoryCooldownStore,
    evaluate_dosing_recommendations,
    normalize_utc,
)
from src.spark.processor import (
    AlertEvent,
    CleanedReading,
    CropThresholds,
    compute_out_of_range_minutes,
    evaluate_alerts,
)

_NUTRIENT_METRICS = ("ph", "ec_ms_cm", "water_temp_c")
_CLIMATE_METRICS = ("air_temp_c", "humidity_pct", "light_lux")


def _to_utc_datetime(value: Any) -> datetime:
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
    elif isinstance(value, datetime):
        dt = value
    else:
        raise TypeError(f"Expected datetime/Timestamp, got {type(value)!r}")
    return normalize_utc(dt)


def _time_key_from_utc(ts_utc: datetime) -> int:
    ts = normalize_utc(ts_utc)
    return ts.year * 1_000_000 + ts.month * 10_000 + ts.day * 100 + ts.hour


def _opt_round(value: Any, digits: int) -> Optional[float]:
    if value is None or pd.isna(value):
        return None
    fval = float(value)
    if math.isnan(fval) or math.isinf(fval):
        return None
    return round(fval, digits)


def _is_valid_float(value: Any) -> bool:
    if value is None or isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        fval = float(value)
        return not (math.isnan(fval) or math.isinf(fval))
    return False


def dataframe_to_cleaned_readings(df: pd.DataFrame) -> List[CleanedReading]:
    """Convert cleaned telemetry DataFrame rows into CleanedReading domain objects."""
    if df.empty:
        return []

    device_ids = df["device_id"].tolist()
    device_types = df["device_type"].tolist()
    zone_ids = df["zone_id"].tolist()
    timestamps = df["normalized_ts_utc"].tolist()

    ph_vals = df["ph"].tolist()
    ec_vals = df["ec_ms_cm"].tolist()
    water_vals = df["water_temp_c"].tolist()
    air_vals = df["air_temp_c"].tolist()
    hum_vals = df["humidity_pct"].tolist()
    lux_vals = df["light_lux"].tolist()
    pump_vals = df["pump_on"].tolist()
    dose_vals = df["dose_ml"].tolist()

    readings: List[CleanedReading] = []
    for idx in range(len(device_ids)):
        dtype = device_types[idx]
        metrics: Dict[str, Any] = {}
        if dtype == "nutrient":
            for name, raw in (
                ("ph", ph_vals[idx]),
                ("ec_ms_cm", ec_vals[idx]),
                ("water_temp_c", water_vals[idx]),
            ):
                if _is_valid_float(raw):
                    metrics[name] = float(raw)
        elif dtype == "climate":
            for name, raw in (
                ("air_temp_c", air_vals[idx]),
                ("humidity_pct", hum_vals[idx]),
                ("light_lux", lux_vals[idx]),
            ):
                if _is_valid_float(raw):
                    metrics[name] = float(raw)
        elif dtype == "pump":
            raw_pump = pump_vals[idx]
            if isinstance(raw_pump, bool):
                metrics["pump_on"] = raw_pump
            raw_dose = dose_vals[idx]
            if _is_valid_float(raw_dose):
                metrics["dose_ml"] = float(raw_dose)

        readings.append(
            CleanedReading(
                device_id=device_ids[idx],
                device_type=dtype,
                zone_id=zone_ids[idx],
                event_time_utc=_to_utc_datetime(timestamps[idx]),
                metrics=metrics,
                was_inconsistent_ts=False,
            )
        )
    return readings


def evaluate_historical_dosing_recommendations(
    readings: Sequence[CleanedReading],
    thresholds_by_zone: Dict[str, CropThresholds],
    pump_devices_by_zone: Dict[str, str],
    cooldown_minutes: int = 15,
    window_minutes: int = 10,
) -> List[DosingRecommendation]:
    """Chronologically apply shared 10-minute Dosing Recommendation rules with Cooldown."""
    nutrient = sorted(
        (r for r in readings if r.device_type == "nutrient"),
        key=lambda r: (normalize_utc(r.event_time_utc), r.device_id),
    )
    if not nutrient:
        return []

    eval_ticks = sorted(
        {
            (
                ts
                if ts.second == 0 and ts.microsecond == 0
                else ts.replace(second=0, microsecond=0) + timedelta(minutes=1)
            )
            for ts in (normalize_utc(r.event_time_utc) for r in nutrient)
        }
    )

    cooldown_store = InMemoryCooldownStore()
    recommendations: List[DosingRecommendation] = []
    left = 0
    right = 0
    total = len(nutrient)
    window_delta = timedelta(minutes=window_minutes)

    for eval_ts in eval_ticks:
        while right < total and normalize_utc(nutrient[right].event_time_utc) <= eval_ts:
            right += 1
        win_start = eval_ts - window_delta
        while left < right and normalize_utc(nutrient[left].event_time_utc) < win_start:
            left += 1
        if left >= right:
            continue
        emitted = evaluate_dosing_recommendations(
            nutrient[left:right],
            thresholds_by_zone=thresholds_by_zone,
            cooldown_store=cooldown_store,
            now_utc=eval_ts,
            window_minutes=window_minutes,
            cooldown_minutes=cooldown_minutes,
            pump_devices_by_zone=pump_devices_by_zone,
            commit_cooldown=True,
        )
        recommendations.extend(emitted)

    return recommendations


def build_dim_time_rows(timestamps_utc: Iterable[datetime]) -> List[Dict[str, Any]]:
    """Build sorted hourly dim_time records from arbitrary UTC timestamps."""
    hours: Dict[int, datetime] = {}
    for raw_ts in timestamps_utc:
        ts = normalize_utc(raw_ts).replace(minute=0, second=0, microsecond=0)
        key = _time_key_from_utc(ts)
        hours.setdefault(key, ts)

    rows: List[Dict[str, Any]] = []
    for key in sorted(hours):
        ts = hours[key]
        rows.append(
            {
                "time_key": key,
                "full_timestamp_utc": ts,
                "date": ts.date(),
                "year": int(ts.year),
                "month": int(ts.month),
                "day": int(ts.day),
                "hour": int(ts.hour),
                "day_of_week": int(ts.isoweekday()),
                "is_daytime": bool(6 <= ts.hour < 18),
            }
        )
    return rows


def compute_hourly_zone_facts(
    cleaned_df: pd.DataFrame,
    cleaned_readings: Sequence[CleanedReading],
    thresholds_by_zone: Dict[str, CropThresholds],
) -> List[HourlyZoneFact]:
    """Aggregate cleaned telemetry and shared Out-of-Range Duration into hourly facts."""
    if cleaned_df.empty:
        return []

    work = cleaned_df.copy()
    ts_series = pd.to_datetime(work["normalized_ts_utc"], utc=True)
    work["time_key"] = (
        ts_series.dt.year * 1_000_000
        + ts_series.dt.month * 10_000
        + ts_series.dt.day * 100
        + ts_series.dt.hour
    ).astype("int64")
    work["bucket_minute"] = ts_series.dt.floor("min")

    counts = (
        work.groupby(["zone_id", "time_key"])
        .size()
        .rename("reading_count")
        .reset_index()
    )

    nut_df = work.loc[work["device_type"] == "nutrient"]
    if not nut_df.empty:
        nut_agg = (
            nut_df.groupby(["zone_id", "time_key"], as_index=False)
            .agg(
                avg_ph=("ph", "mean"),
                min_ph=("ph", "min"),
                max_ph=("ph", "max"),
                avg_ec=("ec_ms_cm", "mean"),
                avg_water_temp=("water_temp_c", "mean"),
            )
        )
    else:
        nut_agg = pd.DataFrame(
            columns=["zone_id", "time_key", "avg_ph", "min_ph", "max_ph", "avg_ec", "avg_water_temp"]
        )

    clm_df = work.loc[work["device_type"] == "climate"]
    if not clm_df.empty:
        clm_agg = (
            clm_df.groupby(["zone_id", "time_key"], as_index=False)
            .agg(
                avg_air_temp=("air_temp_c", "mean"),
                avg_humidity=("humidity_pct", "mean"),
                avg_light_lux=("light_lux", "mean"),
            )
        )
    else:
        clm_agg = pd.DataFrame(
            columns=["zone_id", "time_key", "avg_air_temp", "avg_humidity", "avg_light_lux"]
        )

    pump_df = work.loc[(work["device_type"] == "pump") & (work["pump_on"] == True)]  # noqa: E712
    if not pump_df.empty:
        pump_per_min = (
            pump_df.groupby(["zone_id", "time_key", "bucket_minute"], as_index=False)["dose_ml"]
            .max()
        )
        pump_agg = (
            pump_per_min.groupby(["zone_id", "time_key"], as_index=False)
            .agg(
                pump_active_minutes=("bucket_minute", "count"),
                total_dose_ml=("dose_ml", "sum"),
            )
        )
    else:
        pump_agg = pd.DataFrame(
            columns=["zone_id", "time_key", "pump_active_minutes", "total_dose_ml"]
        )

    oor_rows = compute_out_of_range_minutes(cleaned_readings, thresholds_by_zone)
    oor_by_key: Dict[Tuple[str, int], Tuple[int, int]] = {}
    for item in oor_rows:
        tkey = _time_key_from_utc(item.bucket_minute)
        prev_ph, prev_ec = oor_by_key.get((item.zone_id, tkey), (0, 0))
        oor_by_key[(item.zone_id, tkey)] = (
            prev_ph + (1 if item.ph_out_of_range else 0),
            prev_ec + (1 if item.ec_out_of_range else 0),
        )

    merged = (
        counts.merge(nut_agg, on=["zone_id", "time_key"], how="left")
        .merge(clm_agg, on=["zone_id", "time_key"], how="left")
        .merge(pump_agg, on=["zone_id", "time_key"], how="left")
        .sort_values(["time_key", "zone_id"])
    )

    facts: List[HourlyZoneFact] = []
    for row in merged.to_dict(orient="records"):
        zid = str(row["zone_id"])
        tkey = int(row["time_key"])
        oor_ph, oor_ec = oor_by_key.get((zid, tkey), (0, 0))
        dose_val = _opt_round(row.get("total_dose_ml"), 2)
        active_min = row.get("pump_active_minutes")
        facts.append(
            HourlyZoneFact(
                zone_id=zid,
                time_key=tkey,
                avg_ph=_opt_round(row.get("avg_ph"), 3),
                min_ph=_opt_round(row.get("min_ph"), 3),
                max_ph=_opt_round(row.get("max_ph"), 3),
                avg_ec=_opt_round(row.get("avg_ec"), 3),
                avg_water_temp=_opt_round(row.get("avg_water_temp"), 2),
                avg_air_temp=_opt_round(row.get("avg_air_temp"), 2),
                avg_humidity=_opt_round(row.get("avg_humidity"), 2),
                avg_light_lux=_opt_round(row.get("avg_light_lux"), 2),
                total_dose_ml=0.0 if dose_val is None else dose_val,
                pump_active_minutes=0 if pd.isna(active_min) else int(active_min),
                out_of_range_minutes_ph=oor_ph,
                out_of_range_minutes_ec=oor_ec,
                reading_count=int(row["reading_count"]),
            )
        )
    return facts


def build_star_schema_bundle(
    cleaned_df: pd.DataFrame,
    catalog: MasterCatalog,
    cooldown_minutes: int = 15,
) -> StarSchemaBundle:
    """Build hourly facts, shared-rule Alerts, Dosing Recommendations, and dim_time rows."""
    if cleaned_df.empty:
        return StarSchemaBundle(dim_time_rows=[], hourly_facts=[], alerts=[], recommendations=[])

    # Cross-source dedup prevents backfill/live overlap from double-counting warehouse facts
    dedup_df = (
        cleaned_df.drop_duplicates(
            subset=["device_id", "normalized_ts_iso", "device_type"], keep="first"
        )
        .sort_values(["normalized_ts_utc", "zone_id", "device_id"], kind="mergesort")
        .reset_index(drop=True)
    )

    thresholds_by_zone = catalog.thresholds_by_zone()
    pump_devices = catalog.pump_devices_by_zone()
    cleaned_readings = dataframe_to_cleaned_readings(dedup_df)

    alerts: List[AlertEvent] = evaluate_alerts(cleaned_readings, thresholds_by_zone)
    recommendations: List[DosingRecommendation] = evaluate_historical_dosing_recommendations(
        cleaned_readings,
        thresholds_by_zone=thresholds_by_zone,
        pump_devices_by_zone=pump_devices,
        cooldown_minutes=cooldown_minutes,
    )
    hourly_facts = compute_hourly_zone_facts(dedup_df, cleaned_readings, thresholds_by_zone)

    all_timestamps: List[datetime] = [_to_utc_datetime(ts) for ts in dedup_df["normalized_ts_utc"].tolist()]
    all_timestamps.extend(a.triggered_at for a in alerts)
    all_timestamps.extend(r.created_at for r in recommendations)
    dim_time_rows = build_dim_time_rows(all_timestamps)

    return StarSchemaBundle(
        dim_time_rows=dim_time_rows,
        hourly_facts=hourly_facts,
        alerts=alerts,
        recommendations=recommendations,
    )
