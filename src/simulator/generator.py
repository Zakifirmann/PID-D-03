"""Pure-Python telemetry simulator with diurnal physics and Dirty Data Injection."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import math
import random
from typing import Any
import uuid

from src.simulator.catalog import (
    DEFAULT_DEVICES,
    DEFAULT_ZONES,
    DeviceSpec,
    SimulationBatch,
    ZoneSpec,
    build_manifest_entries,
)

_WIB_TZ = timezone(timedelta(hours=7))

_OUT_OF_RANGE_SAMPLES: dict[str, tuple[float, float]] = {
    "ph": (-1.4, 15.2),
    "ec_ms_cm": (-2.5, 25.0),
    "water_temp_c": (-12.0, 95.0),
    "air_temp_c": (-15.0, 88.0),
    "humidity_pct": (-10.0, 130.0),
    "light_lux": (-500.0, 220000.0),
}


def topic_for_reading(reading: dict[str, Any], prefix: str = "greenhouse/sensors") -> str:
    """Build hierarchical MQTT topic for a Telemetry Reading."""
    return f"{prefix}/{reading['zone_id']}/{reading['device_type']}/{reading['device_id']}"


def next_tick_timestamp(
    now_utc: datetime,
    last_tick_utc: datetime | None,
) -> datetime:
    """Return a strictly increasing whole-second UTC timestamp to prevent sleep-jitter collisions."""
    snapped = now_utc.astimezone(timezone.utc).replace(microsecond=0)
    if last_tick_utc is not None and snapped <= last_tick_utc:
        return last_tick_utc + timedelta(seconds=1)
    return snapped


@dataclass
class _ZonePhysicsState:
    ph: float
    ec_ms_cm: float
    ph_direction: float
    ec_direction: float
    pump_on: bool = False
    dose_ml: float = 0.0


class GreenhouseSimulator:
    """Simulates 20 greenhouse Devices across 4 Zones."""

    def __init__(
        self,
        dirty_rate: float = 0.05,
        seed: int | None = None,
        source: str = "live",
        run_id: str | None = None,
        zones: tuple[ZoneSpec, ...] = DEFAULT_ZONES,
        devices: tuple[DeviceSpec, ...] = DEFAULT_DEVICES,
    ) -> None:
        if not 0.0 <= dirty_rate <= 1.0:
            raise ValueError(f"dirty_rate must be between 0.0 and 1.0, got {dirty_rate}")
        self.dirty_rate = dirty_rate
        self.source = source
        self.run_id = run_id or str(uuid.uuid4())
        self.zones = {z.zone_id: z for z in zones}
        self.devices = devices
        self._rng = random.Random(seed)
        self._states = self._init_zone_states()
        self._ts_variant_idx = 0

    def _init_zone_states(self) -> dict[str, _ZonePhysicsState]:
        states: dict[str, _ZonePhysicsState] = {}
        for idx, (zone_id, zone) in enumerate(self.zones.items()):
            crop = zone.crop
            ph_mid = (crop.ph_min + crop.ph_max) / 2.0
            ec_mid = (crop.ec_min + crop.ec_max) / 2.0
            # Start alternating zones near an edge so live demo observes breaches promptly.
            if idx % 2 == 1:
                ph_start = crop.ph_max - 0.05
                ec_start = crop.ec_min + 0.04
                ph_dir, ec_dir = 1.0, -1.0
            else:
                ph_start = ph_mid
                ec_start = ec_mid
                ph_dir, ec_dir = (-1.0 if idx == 0 else 1.0), (1.0 if idx == 0 else -1.0)
            states[zone_id] = _ZonePhysicsState(
                ph=ph_start,
                ec_ms_cm=ec_start,
                ph_direction=ph_dir,
                ec_direction=ec_dir,
            )
        return states

    def _advance_zone_physics(self, zone: ZoneSpec, dt_seconds: float) -> _ZonePhysicsState:
        state = self._states[zone.zone_id]
        crop = zone.crop
        dt_minutes = max(dt_seconds, 0.1) / 60.0
        ph_mid = (crop.ph_min + crop.ph_max) / 2.0
        ec_mid = (crop.ec_min + crop.ec_max) / 2.0

        if state.pump_on:
            state.ph = self._step_toward(state.ph, ph_mid, 0.12 * dt_minutes)
            state.ec_ms_cm = self._step_toward(state.ec_ms_cm, ec_mid, 0.09 * dt_minutes)

            ph_band_ok = abs(state.ph - ph_mid) <= 0.12 * (crop.ph_max - crop.ph_min)
            ec_band_ok = abs(state.ec_ms_cm - ec_mid) <= 0.12 * (crop.ec_max - crop.ec_min)
            if ph_band_ok and ec_band_ok:
                state.pump_on = False
                state.dose_ml = 0.0
                state.ph_direction *= -1.0
                state.ec_direction *= -1.0
        else:
            state.ph += state.ph_direction * 0.025 * zone.drift_intensity * dt_minutes
            state.ec_ms_cm += state.ec_direction * 0.018 * zone.drift_intensity * dt_minutes
            state.ph = max(3.5, min(9.5, state.ph))
            state.ec_ms_cm = max(0.3, min(4.5, state.ec_ms_cm))

            ph_breached = state.ph < (crop.ph_min - 0.08) or state.ph > (crop.ph_max + 0.08)
            ec_breached = state.ec_ms_cm < (crop.ec_min - 0.06) or state.ec_ms_cm > (crop.ec_max + 0.06)
            if ph_breached or ec_breached:
                state.pump_on = True
                state.dose_ml = round(10.0 * zone.drift_intensity, 2)

        return state

    @staticmethod
    def _step_toward(value: float, target: float, step: float) -> float:
        if abs(value - target) <= step:
            return target
        return value + math.copysign(step, target - value)

    def _diurnal_environment(self, zone: ZoneSpec, ts_utc: datetime) -> dict[str, float]:
        crop = zone.crop
        hour = ts_utc.hour + ts_utc.minute / 60.0 + ts_utc.second / 3600.0
        solar_fraction = math.sin(math.pi * (hour - 6.0) / 12.0) if 6.0 <= hour <= 18.0 else 0.0
        thermal_wave = math.sin(2.0 * math.pi * (hour - 8.0) / 24.0)

        air_mid = (crop.air_temp_min + crop.air_temp_max) / 2.0
        water_mid = (crop.water_temp_min + crop.water_temp_max) / 2.0
        hum_mid = (crop.humidity_min + crop.humidity_max) / 2.0

        return {
            "air_temp_c": air_mid + 3.2 * thermal_wave,
            "water_temp_c": water_mid + 1.6 * thermal_wave,
            "humidity_pct": max(20.0, min(95.0, hum_mid - 8.5 * thermal_wave)),
            "light_lux": 35000.0 * solar_fraction if solar_fraction > 0.0 else self._rng.uniform(0.0, 2.0),
        }

    def _format_inconsistent_timestamp(self, ts_utc: datetime) -> int | str:
        variant = self._ts_variant_idx % 3
        self._ts_variant_idx += 1
        if variant == 0:
            return int(ts_utc.timestamp())
        if variant == 1:
            return int(ts_utc.timestamp() * 1000)
        return ts_utc.astimezone(_WIB_TZ).isoformat()

    def _maybe_inject_dirty(
        self,
        reading: dict[str, Any],
        ts_utc: datetime,
    ) -> tuple[list[dict[str, Any]], str | None]:
        if self.dirty_rate <= 0.0 or self._rng.random() >= self.dirty_rate:
            return [reading], None

        if reading["device_type"] == "pump":
            dirty_type = self._rng.choice(("inconsistent_timestamp", "duplicate_message"))
        else:
            dirty_type = self._rng.choice(
                ("out_of_range", "null_value", "inconsistent_timestamp", "duplicate_message")
            )

        if dirty_type == "out_of_range":
            metric = self._rng.choice(tuple(reading["data"].keys()))
            reading["data"][metric] = self._rng.choice(_OUT_OF_RANGE_SAMPLES[metric])
            return [reading], dirty_type

        if dirty_type == "null_value":
            keys = tuple(reading["data"].keys())
            if self._rng.random() < 0.2:
                for key in keys:
                    reading["data"][key] = None
            else:
                reading["data"][self._rng.choice(keys)] = None
            return [reading], dirty_type

        if dirty_type == "inconsistent_timestamp":
            reading["timestamp"] = self._format_inconsistent_timestamp(ts_utc)
            return [reading], dirty_type

        return [reading, copy.deepcopy(reading)], "duplicate_message"

    def step(self, timestamp_utc: datetime, dt_seconds: float = 1.0) -> SimulationBatch:
        """Advance simulation by dt_seconds and emit Telemetry Readings plus manifest entries."""
        ts_utc = timestamp_utc.astimezone(timezone.utc)
        iso_ts = ts_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

        zone_states = {
            zone_id: self._advance_zone_physics(zone, dt_seconds)
            for zone_id, zone in self.zones.items()
        }
        zone_env = {
            zone_id: self._diurnal_environment(zone, ts_utc)
            for zone_id, zone in self.zones.items()
        }

        readings: list[dict[str, Any]] = []
        dirty_counts: dict[tuple[str, str], int] = {}

        for device in self.devices:
            state = zone_states[device.zone_id]
            env = zone_env[device.zone_id]

            if device.device_type == "nutrient":
                data: dict[str, Any] = {
                    "ph": round(state.ph + self._rng.uniform(-0.02, 0.02), 2),
                    "ec_ms_cm": round(state.ec_ms_cm + self._rng.uniform(-0.02, 0.02), 2),
                    "water_temp_c": round(env["water_temp_c"] + self._rng.uniform(-0.15, 0.15), 2),
                }
            elif device.device_type == "climate":
                light_val = env["light_lux"]
                if light_val > 10.0:
                    light_val = max(0.0, light_val + self._rng.uniform(-50.0, 50.0))
                data = {
                    "air_temp_c": round(env["air_temp_c"] + self._rng.uniform(-0.2, 0.2), 2),
                    "humidity_pct": round(env["humidity_pct"] + self._rng.uniform(-0.5, 0.5), 2),
                    "light_lux": round(light_val, 1),
                }
            else:
                data = {"pump_on": state.pump_on, "dose_ml": state.dose_ml}

            base_reading = {
                "device_id": device.device_id,
                "device_type": device.device_type,
                "zone_id": device.zone_id,
                "timestamp": iso_ts,
                "data": data,
            }
            emitted, dirty_type = self._maybe_inject_dirty(base_reading, ts_utc)
            readings.extend(emitted)
            if dirty_type is not None:
                key = (dirty_type, device.zone_id)
                dirty_counts[key] = dirty_counts.get(key, 0) + 1

        manifest_entries = build_manifest_entries(
            dirty_counts,
            run_id=self.run_id,
            source=self.source,
            window_start=ts_utc,
            window_end=ts_utc,
        )
        return SimulationBatch(readings=readings, manifest_entries=manifest_entries)