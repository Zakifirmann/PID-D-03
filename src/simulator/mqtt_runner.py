"""MQTT transport runner for GreenhouseSimulator."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import signal
import time
import paho.mqtt.client as mqtt

from src.simulator.backfill import load_catalog_from_mysql
from src.simulator.catalog import (
    DEFAULT_DEVICES,
    DEFAULT_ZONES,
    DeviceSpec,
    ManifestSink,
    StdoutManifestSink,
    ZoneSpec,
    build_manifest_entries,
)
from src.simulator.generator import (
    GreenhouseSimulator,
    next_tick_timestamp,
    topic_for_reading,
)
from src.simulator.mongo_sink import MongoManifestSink


def _flush_manifest_buffer(
    buffer: dict[tuple[str, str], int],
    window_start: datetime,
    window_end: datetime,
    run_id: str,
    source: str,
    sink: ManifestSink,
) -> None:
    if not buffer:
        return
    entries = build_manifest_entries(
        buffer,
        run_id=run_id,
        source=source,
        window_start=window_start,
        window_end=window_end,
    )
    sink.write_manifest(entries)
    buffer.clear()


def _connect_mqtt_with_retry(host: str, port: int) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    delay = 1.0
    while True:
        try:
            client.connect(host, port, keepalive=60)
            client.loop_start()
            return client
        except OSError as exc:
            print(f"Waiting for MQTT broker {host}:{port} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)


def _resolve_manifest_sink(explicit_sink: ManifestSink | None) -> ManifestSink:
    if explicit_sink is not None:
        return explicit_sink
    if os.getenv("MANIFEST_SINK", "").lower() != "stdout" and os.getenv("MONGO_HOST"):
        return MongoManifestSink.from_env()
    return StdoutManifestSink()


def _resolve_simulator_catalog() -> tuple[tuple[ZoneSpec, ...], tuple[DeviceSpec, ...]]:
    if not os.getenv("MYSQL_HOST"):
        return DEFAULT_ZONES, DEFAULT_DEVICES
    try:
        return load_catalog_from_mysql()
    except Exception as exc:
        print(f"Failed to load MySQL catalog ({exc}); falling back to default catalog", flush=True)
        return DEFAULT_ZONES, DEFAULT_DEVICES


def run_live_loop(manifest_sink: ManifestSink | None = None) -> None:
    """Publish live Telemetry Readings at SIM_RATE_HZ and flush manifest summaries."""
    mqtt_host = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    topic_prefix = os.getenv("MQTT_TOPIC_PREFIX", "greenhouse/sensors")
    rate_hz = float(os.getenv("SIM_RATE_HZ", "1.0"))
    dirty_rate = float(os.getenv("SIM_DIRTY_RATE", "0.05"))
    flush_interval_s = float(os.getenv("MANIFEST_FLUSH_SECONDS", "10.0"))

    sink = _resolve_manifest_sink(manifest_sink)
    zones, devices = _resolve_simulator_catalog()
    sim = GreenhouseSimulator(zones=zones, devices=devices, dirty_rate=dirty_rate, source="live")
    client = _connect_mqtt_with_retry(mqtt_host, mqtt_port)

    running = True

    def _stop_handler(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop_handler)
    signal.signal(signal.SIGINT, _stop_handler)

    interval_s = 1.0 / max(rate_hz, 0.1)
    manifest_buffer: dict[tuple[str, str], int] = {}
    window_start = datetime.now(timezone.utc)
    last_flush_mono = time.monotonic()
    last_tick_utc: datetime | None = None

    print(
        f"Simulator started: devices={len(sim.devices)} rate_hz={rate_hz} "
        f"dirty_rate={dirty_rate} mqtt={mqtt_host}:{mqtt_port}",
        flush=True,
    )

    try:
        while running:
            tick_start_mono = time.monotonic()
            now_utc = datetime.now(timezone.utc)
            tick_utc = next_tick_timestamp(now_utc, last_tick_utc)
            last_tick_utc = tick_utc
            batch = sim.step(tick_utc, dt_seconds=interval_s)

            for reading in batch.readings:
                topic = topic_for_reading(reading, prefix=topic_prefix)
                client.publish(topic, json.dumps(reading), qos=0, retain=False)

            for entry in batch.manifest_entries:
                key = (entry.dirty_type, entry.zone_id)
                manifest_buffer[key] = manifest_buffer.get(key, 0) + entry.injected_count

            if (tick_start_mono - last_flush_mono) >= flush_interval_s:
                _flush_manifest_buffer(
                    manifest_buffer,
                    window_start,
                    tick_utc,
                    sim.run_id,
                    sim.source,
                    sink,
                )
                window_start = tick_utc
                last_flush_mono = tick_start_mono

            elapsed = time.monotonic() - tick_start_mono
            sleep_for = interval_s - elapsed
            if sleep_for > 0.0:
                time.sleep(sleep_for)
    finally:
        _flush_manifest_buffer(
            manifest_buffer,
            window_start,
            last_tick_utc or datetime.now(timezone.utc),
            sim.run_id,
            sim.source,
            sink,
        )
        client.loop_stop()
        client.disconnect()
        close_fn = getattr(sink, "close", None)
        if callable(close_fn):
            close_fn()


if __name__ == "__main__":
    run_live_loop()
