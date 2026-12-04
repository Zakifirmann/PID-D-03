from datetime import datetime, timezone
import json
from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def test_bridge_extracts_zone_key_and_preserves_dirty_readings_byte_for_byte() -> None:
    from src.bridge.transform import extract_kafka_key

    dirty_samples = [
        {"device_id": "BED-01-NUT-1", "device_type": "nutrient", "zone_id": "BED-01", "timestamp": "2026-11-24T08:00:00Z", "data": {"ph": 15.2, "ec_ms_cm": -2.5, "water_temp_c": 22.0}},
        {"device_id": "BED-02-CLM-1", "device_type": "climate", "zone_id": "BED-02", "timestamp": "2026-11-24T08:00:00Z", "data": {"air_temp_c": None, "humidity_pct": 65.0, "light_lux": 12000.0}},
        {"device_id": "BED-03-NUT-2", "device_type": "nutrient", "zone_id": "BED-03", "timestamp": 1795507200, "data": {"ph": 6.1, "ec_ms_cm": 1.6, "water_temp_c": 22.5}},
        {"device_id": "BED-04-PUMP-1", "device_type": "pump", "zone_id": "BED-04", "timestamp": "2026-11-24T15:00:00+07:00", "data": {"pump_on": True, "dose_ml": 15.0}},
    ]
    for sample in dirty_samples:
        raw_bytes = json.dumps(sample).encode("utf-8")
        key, forwarded_bytes = extract_kafka_key(raw_bytes)
        assert key == sample["zone_id"]
        assert forwarded_bytes == raw_bytes

    malformed = b"{not-valid-json"
    bad_key, bad_forwarded = extract_kafka_key(malformed)
    assert bad_key == "unknown"
    assert bad_forwarded == malformed


def test_raw_mongo_document_preserves_dirty_fields_and_adds_metadata() -> None:
    from src.bridge.transform import build_raw_mongo_document

    raw_reading = {
        "device_id": "BED-02-NUT-1",
        "device_type": "nutrient",
        "zone_id": "BED-02",
        "timestamp": 1795507200000,
        "data": {"ph": 15.2, "ec_ms_cm": None, "water_temp_c": 22.4},
    }
    raw_bytes = json.dumps(raw_reading).encode("utf-8")
    ingested_at = datetime(2026, 11, 24, 8, 15, 0, tzinfo=timezone.utc)

    doc = build_raw_mongo_document(raw_bytes, ingested_at=ingested_at, source="live")
    assert doc["device_id"] == "BED-02-NUT-1"
    assert doc["device_type"] == "nutrient"
    assert doc["zone_id"] == "BED-02"
    assert doc["timestamp"] == 1795507200000
    assert doc["data"] == {"ph": 15.2, "ec_ms_cm": None, "water_temp_c": 22.4}
    assert doc["ingested_at"] == ingested_at
    assert doc["source"] == "live"


def test_mongo_manifest_sink_writes_entries_without_touching_readings() -> None:
    from src.simulator.catalog import ManifestEntry
    from src.simulator.mongo_sink import MongoManifestSink

    class FakeCollection:
        def __init__(self) -> None:
            self.inserted: list[dict] = []

        def insert_many(self, docs: list[dict]) -> None:
            self.inserted.extend(docs)

    fake_manifest = FakeCollection()
    sink = MongoManifestSink(collection=fake_manifest)

    sink.write_manifest([])
    assert fake_manifest.inserted == []

    win_start = datetime(2026, 11, 24, 8, 15, 0, tzinfo=timezone.utc)
    win_end = datetime(2026, 11, 24, 8, 15, 10, tzinfo=timezone.utc)
    entry = ManifestEntry(
        run_id="run-123",
        source="live",
        dirty_type="out_of_range",
        zone_id="BED-02",
        injected_count=3,
        window_start=win_start,
        window_end=win_end,
    )
    sink.write_manifest([entry])

    assert len(fake_manifest.inserted) == 1
    written = fake_manifest.inserted[0]
    assert written["run_id"] == "run-123"
    assert written["source"] == "live"
    assert written["dirty_type"] == "out_of_range"
    assert written["zone_id"] == "BED-02"
    assert written["injected_count"] == 3
    assert written["window_start"] == win_start
    assert written["window_end"] == win_end
    assert "written_at" in written and written["written_at"].tzinfo == timezone.utc


def test_docker_compose_adds_kraft_kafka_mongodb_bridge_and_raw_consumer_within_budget() -> None:
    import yaml

    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services", {})
    volumes = compose.get("volumes", {})

    assert "zookeeper" not in services
    forbidden_sidecars = {"phpmyadmin", "mongo-express", "kafka-ui", "ksqldb"}
    assert forbidden_sidecars.isdisjoint(services.keys())

    kafka = services["kafka"]
    assert kafka["image"] == "apache/kafka:3.8.0"
    assert kafka["environment"]["KAFKA_PROCESS_ROLES"] == "broker,controller"
    assert "KAFKA_HEAP_OPTS" in kafka["environment"]
    assert kafka["mem_limit"] in {"512m", "640m", "768m"}
    assert "healthcheck" in kafka

    mongodb = services["mongodb"]
    assert mongodb["image"] == "mongo:7.0"
    assert "--wiredTigerCacheSizeGB" in " ".join(mongodb.get("command", []))
    assert mongodb["mem_limit"] in {"384m", "512m"}
    assert "healthcheck" in mongodb
    assert "kafka_data" in volumes and "mongo_data" in volumes

    for svc_name in ("bridge", "mongo-consumer"):
        svc = services[svc_name]
        assert svc["mem_limit"] in {"64m", "96m", "128m"}

    assert services["bridge"]["depends_on"]["kafka"]["condition"] == "service_healthy"
    assert services["bridge"]["depends_on"]["mosquitto"]["condition"] == "service_healthy"
    assert services["mongo-consumer"]["depends_on"]["kafka"]["condition"] == "service_healthy"
    assert services["mongo-consumer"]["depends_on"]["mongodb"]["condition"] == "service_healthy"

    sim = services["simulator"]
    assert sim["depends_on"]["mongodb"]["condition"] == "service_healthy"
    assert "MONGO_COLLECTION_MANIFEST" in sim["environment"]


def test_zone_partition_mapping_distributes_all_four_beds_across_partitions() -> None:
    from src.bridge.transform import partition_for_zone

    partitions = {zone: partition_for_zone(zone, 3) for zone in ("BED-01", "BED-02", "BED-03", "BED-04")}
    assert len(set(partitions.values())) == 3


@pytest.mark.integration
def test_live_mongodb_receives_all_20_devices_indexes_and_manifest() -> None:
    from pymongo import MongoClient
    from src.etl.env import load_env_map

    env = load_env_map(PROJECT_ROOT)

    client = MongoClient(
        host="127.0.0.1",
        port=int(env.get("MONGO_PORT") or 27017),
        username=env.get("MONGO_INITDB_ROOT_USERNAME") or "root",
        password=env.get("MONGO_INITDB_ROOT_PASSWORD") or "changeme_mongo",
        authSource="admin",
        serverSelectionTimeoutMS=3000,
    )
    try:
        db = client[env.get("MONGO_DB") or "greenhouse_raw"]
        readings = db[env.get("MONGO_COLLECTION_READINGS") or "sensor_readings"]
        manifest = db[env.get("MONGO_COLLECTION_MANIFEST") or "dirty_injection_manifest"]

        assert readings.count_documents({"source": "live"}) >= 20
        devices = readings.distinct("device_id", {"source": "live"})
        assert len(devices) == 20
        indexes = set(readings.index_information().keys())
        assert {"zone_id_1_ingested_at_-1", "source_1_ingested_at_-1"}.issubset(indexes)
        assert manifest.count_documents({"source": "live"}) >= 1
    finally:
        client.close()


def test_ensure_kafka_topics_creates_each_topic_independently(monkeypatch) -> None:
    from kafka.errors import TopicAlreadyExistsError
    from src.bridge.mqtt_to_kafka import ensure_kafka_topics

    created_topics: list[str] = []

    class _FakeAdmin:
        def __init__(self, **_kwargs) -> None:
            self.closed = False

        def create_topics(self, new_topics, validate_only=False) -> None:
            assert validate_only is False
            assert len(new_topics) == 1
            topic_name = new_topics[0].name
            if topic_name == "greenhouse.telemetry.raw":
                raise TopicAlreadyExistsError("already exists")
            created_topics.append(topic_name)

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr("src.bridge.mqtt_to_kafka.KafkaAdminClient", _FakeAdmin)
    ensure_kafka_topics(
        "kafka:29092",
        [("greenhouse.telemetry.raw", 3), ("greenhouse.recommendations", 3)],
    )
    assert created_topics == ["greenhouse.recommendations"]


def test_flush_pending_inserts_and_commits_then_clears() -> None:
    from src.bridge.kafka_to_mongo import _flush_pending

    class _FakeReadingsColl:
        def __init__(self) -> None:
            self.batches: list[list[dict]] = []

        def insert_many(self, docs) -> None:
            self.batches.append(list(docs))

    class _FakeConsumer:
        def __init__(self) -> None:
            self.commits = 0

        def commit(self) -> None:
            self.commits += 1

    coll = _FakeReadingsColl()
    consumer = _FakeConsumer()
    pending = [{"raw": 1}, {"raw": 2}]

    _flush_pending(coll, consumer, pending)
    assert coll.batches == [[{"raw": 1}, {"raw": 2}]]
    assert consumer.commits == 1
    assert pending == []
