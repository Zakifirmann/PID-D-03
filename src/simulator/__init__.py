"""Pure-Python telemetry simulator package for Smart Greenhouse Hydroponics."""

from src.simulator.catalog import (
    DEFAULT_CROPS,
    DEFAULT_DEVICES,
    DEFAULT_ZONES,
    CropProfile,
    DeviceSpec,
    InMemoryManifestSink,
    ManifestEntry,
    ManifestSink,
    SimulationBatch,
    StdoutManifestSink,
    ZoneSpec,
)
from src.simulator.generator import GreenhouseSimulator, topic_for_reading

__all__ = [
    "CropProfile",
    "DEFAULT_CROPS",
    "DEFAULT_DEVICES",
    "DEFAULT_ZONES",
    "DeviceSpec",
    "GreenhouseSimulator",
    "InMemoryManifestSink",
    "ManifestEntry",
    "ManifestSink",
    "SimulationBatch",
    "StdoutManifestSink",
    "ZoneSpec",
    "topic_for_reading",
]
