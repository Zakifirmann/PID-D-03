"""MQTT-to-Kafka raw passthrough bridge and topic initializer."""

from __future__ import annotations

import os
import signal
import time
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import paho.mqtt.client as mqtt

from src.bridge.transform import extract_kafka_key


def ensure_kafka_topics(bootstrap_servers: str, topic_specs: list[tuple[str, int]]) -> None:
    """Create required Kafka topics idempotently with startup retry."""
    delay = 1.0
    while True:
        admin: KafkaAdminClient | None = None
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
            new_topics = [
                NewTopic(name=name, num_partitions=partitions, replication_factor=1)
                for name, partitions in topic_specs
            ]
            try:
                admin.create_topics(new_topics=new_topics, validate_only=False)
                print(f"Created Kafka topics: {[name for name, _ in topic_specs]}", flush=True)
            except TopicAlreadyExistsError:
                pass
            return
        except Exception as exc:
            print(f"Waiting for Kafka admin {bootstrap_servers} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)
        finally:
            if admin is not None:
                admin.close()


def _connect_producer(bootstrap_servers: str) -> KafkaProducer:
    delay = 1.0
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                key_serializer=lambda k: k.encode("utf-8"),
            )
        except Exception as exc:
            print(f"Waiting for Kafka producer {bootstrap_servers} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)


def run_bridge() -> None:
    """Subscribe to MQTT sensor topics and forward raw bytes verbatim to Kafka."""
    mqtt_host = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    topic_prefix = os.getenv("MQTT_TOPIC_PREFIX", "greenhouse/sensors")
    mqtt_sub_topic = f"{topic_prefix.rstrip('/')}/#"

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic_raw = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")
    topic_recs = os.getenv("KAFKA_TOPIC_RECOMMENDATIONS", "greenhouse.recommendations")

    ensure_kafka_topics(bootstrap, [(topic_raw, 3), (topic_recs, 3)])
    producer = _connect_producer(bootstrap)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(mqtt_client: mqtt.Client, _userdata: object, _flags: object, reason_code: object, _props: object = None) -> None:
        print(f"Bridge connected to MQTT {mqtt_host}:{mqtt_port} rc={reason_code}", flush=True)
        mqtt_client.subscribe(mqtt_sub_topic)

    def on_message(_mqtt_client: mqtt.Client, _userdata: object, msg: mqtt.MQTTMessage) -> None:
        key, raw_bytes = extract_kafka_key(msg.payload)
        producer.send(topic_raw, key=key, value=raw_bytes)

    client.on_connect = on_connect
    client.on_message = on_message

    delay = 1.0
    while True:
        try:
            client.connect(mqtt_host, mqtt_port, keepalive=60)
            break
        except OSError as exc:
            print(f"Waiting for MQTT broker {mqtt_host}:{mqtt_port} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)

    def _stop_handler(_signum: int, _frame: object) -> None:
        client.disconnect()

    signal.signal(signal.SIGTERM, _stop_handler)
    signal.signal(signal.SIGINT, _stop_handler)

    try:
        client.loop_forever()
    finally:
        producer.flush(timeout=5)
        producer.close()


if __name__ == "__main__":
    run_bridge()
