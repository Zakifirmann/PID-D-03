"""Domain catalog, defaults, and Ground-Truth Manifest sink interfaces."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import json
from typing import Any, Protocol


@dataclass(frozen=True)
class CropProfile:
    """Optimal nutrient and climate thresholds for a Crop."""

    crop_code: str
    crop_name: str
    ph_min: float
    ph_max: float
    ec_min: float
    ec_max: float
    water_temp_min: float
    water_temp_max: float
    air_temp_min: float
    air_temp_max: float
    humidity_min: float
    humidity_max: float


@dataclass(frozen=True)
class ZoneSpec:
    """Simulated hydroponic Zone paired with one Crop and drift intensity."""

    zone_id: str
    zone_name: str
    crop: CropProfile
    drift_intensity: float = 1.0


@dataclass(frozen=True)
class DeviceSpec:
    """Simulated Device assigned to a Zone."""

    device_id: str
    device_type: str
    zone_id: str


@dataclass(frozen=True)
class ManifestEntry:
    """Audit count entry written to the Ground-Truth Manifest."""

    run_id: str
    source: str
    dirty_type: str
    zone_id: str
    injected_count: int
    window_start: datetime
    window_end: datetime


@dataclass
class SimulationBatch:
    """Single simulation tick output containing readings and manifest entries."""

    readings: list[dict[str, Any]] = field(default_factory=list)
    manifest_entries: list[ManifestEntry] = field(default_factory=list)


class ManifestSink(Protocol):
    """Output boundary for persisting Ground-Truth Manifest counts."""

    def write_manifest(self, entries: list[ManifestEntry]) -> None:
        """Persist aggregated Ground-Truth Manifest entries."""


def build_manifest_entries(
    counts: dict[tuple[str, str], int],
    run_id: str,
    source: str,
    window_start: datetime,
    window_end: datetime,
) -> list[ManifestEntry]:
    """Convert aggregated (dirty_type, zone_id) counts into sorted ManifestEntry items."""
    return [
        ManifestEntry(
            run_id=run_id,
            source=source,
            dirty_type=dirty_type,
            zone_id=zone_id,
            injected_count=count,
            window_start=window_start,
            window_end=window_end,
        )
        for (dirty_type, zone_id), count in sorted(counts.items())
    ]


class InMemoryManifestSink:
    """Collects Ground-Truth Manifest entries in memory for testing."""

    def __init__(self) -> None:
        self.entries: list[ManifestEntry] = []

    def write_manifest(self, entries: list[ManifestEntry]) -> None:
        self.entries.extend(entries)

    def totals_by_type(self) -> dict[str, int]:
        totals: dict[str, int] = {}
        for entry in self.entries:
            totals[entry.dirty_type] = totals.get(entry.dirty_type, 0) + entry.injected_count
        return totals


class StdoutManifestSink:
    """Emits Ground-Truth Manifest summaries as JSON lines to stdout."""

    def write_manifest(self, entries: list[ManifestEntry]) -> None:
        for entry in entries:
            summary = {
                "event": "ground_truth_manifest",
                "run_id": entry.run_id,
                "source": entry.source,
                "dirty_type": entry.dirty_type,
                "zone_id": entry.zone_id,
                "injected_count": entry.injected_count,
                "window_start": entry.window_start.isoformat(),
                "window_end": entry.window_end.isoformat(),
            }
            print(json.dumps(summary), flush=True)


DEFAULT_CROPS: dict[str, CropProfile] = {
    "LETTUCE": CropProfile("LETTUCE", "Selada (Lettuce)", 5.5, 6.5, 1.2, 1.8, 18.0, 24.0, 18.0, 26.0, 55.0, 75.0),
    "BOK_CHOY": CropProfile("BOK_CHOY", "Pakcoy (Bok Choy)", 6.0, 7.0, 1.5, 2.2, 18.0, 25.0, 20.0, 28.0, 55.0, 80.0),
    "WATER_SPINACH": CropProfile("WATER_SPINACH", "Kangkung (Water Spinach)", 5.5, 6.5, 1.4, 2.0, 20.0, 26.0, 22.0, 30.0, 60.0, 80.0),
    "CHERRY_TOMATO": CropProfile("CHERRY_TOMATO", "Tomat Ceri (Cherry Tomato)", 5.8, 6.5, 2.0, 2.4, 19.0, 25.0, 20.0, 29.0, 50.0, 75.0),
}

DEFAULT_ZONES: tuple[ZoneSpec, ...] = (
    ZoneSpec("BED-01", "Hydroponic Bed 01 - Selada", DEFAULT_CROPS["LETTUCE"], drift_intensity=0.8),
    ZoneSpec("BED-02", "Hydroponic Bed 02 - Pakcoy", DEFAULT_CROPS["BOK_CHOY"], drift_intensity=1.0),
    ZoneSpec("BED-03", "Hydroponic Bed 03 - Kangkung", DEFAULT_CROPS["WATER_SPINACH"], drift_intensity=1.2),
    ZoneSpec("BED-04", "Hydroponic Bed 04 - Tomat Ceri", DEFAULT_CROPS["CHERRY_TOMATO"], drift_intensity=1.5),
)

DEFAULT_DEVICES: tuple[DeviceSpec, ...] = tuple(
    device
    for zone in DEFAULT_ZONES
    for device in (
        DeviceSpec(f"{zone.zone_id}-NUT-1", "nutrient", zone.zone_id),
        DeviceSpec(f"{zone.zone_id}-NUT-2", "nutrient", zone.zone_id),
        DeviceSpec(f"{zone.zone_id}-CLM-1", "climate", zone.zone_id),
        DeviceSpec(f"{zone.zone_id}-CLM-2", "climate", zone.zone_id),
        DeviceSpec(f"{zone.zone_id}-PUMP-1", "pump", zone.zone_id),
    )
)
