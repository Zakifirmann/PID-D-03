"""MQTT-to-Kafka raw passthrough bridge and topic initializer."""

from __future__ import annotations

import os
import signal
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import paho.mqtt.client as mqtt

from src.bridge.retry import retry_with_backoff
from src.bridge.transform import extract_kafka_key, partition_for_zone


def ensure_kafka_topics(bootstrap_servers: str, topic_specs: list[tuple[str, int]]) -> None:
    """Create required Kafka topics idempotently one-by-one with startup retry."""

    def _create() -> None:
        admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
        created: list[str] = []
        try:
            for name, partitions in topic_specs:
                topic = NewTopic(name=name, num_partitions=partitions, replication_factor=1)
                try:
                    admin.create_topics(new_topics=[topic], validate_only=False)
                    created.append(name)
                except TopicAlreadyExistsError:
                    pass
            if created:
                print(f"Created Kafka topics: {created}", flush=True)
        finally:
            admin.close()

    retry_with_backoff(f"Kafka admin {bootstrap_servers}", _create)


def run_bridge() -> None:
    """Subscribe to MQTT sensor topics and forward raw bytes verbatim to Kafka."""
    mqtt_host = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    topic_prefix = os.getenv("MQTT_TOPIC_PREFIX", "greenhouse/sensors")
    mqtt_sub_topic = f"{topic_prefix.rstrip('/')}/#"

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic_raw = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")
    topic_alerts = os.getenv("KAFKA_TOPIC_ALERTS", "greenhouse.alerts")
    topic_recs = os.getenv("KAFKA_TOPIC_RECOMMENDATIONS", "greenhouse.recommendations")

    ensure_kafka_topics(bootstrap, [(topic_raw, 3), (topic_alerts, 3), (topic_recs, 3)])
    producer = retry_with_backoff(
        f"Kafka producer {bootstrap}",
        lambda: KafkaProducer(
            bootstrap_servers=bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",
            retries=3,
        ),
    )

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    def on_connect(mqtt_client: mqtt.Client, _userdata: object, _flags: object, reason_code: object, _props: object = None) -> None:
        print(f"Bridge connected to MQTT {mqtt_host}:{mqtt_port} rc={reason_code}", flush=True)
        mqtt_client.subscribe(mqtt_sub_topic)

    def _on_send_error(exc: BaseException) -> None:
        print(f"Kafka send failed on topic={topic_raw}: {exc}", flush=True)

    def on_message(_mqtt_client: mqtt.Client, _userdata: object, msg: mqtt.MQTTMessage) -> None:
        key, raw_bytes = extract_kafka_key(msg.payload)
        future = producer.send(
            topic_raw,
            key=key,
            value=raw_bytes,
            partition=partition_for_zone(key, num_partitions=3),
        )
        future.add_errback(_on_send_error)

    client.on_connect = on_connect
    client.on_message = on_message

    retry_with_backoff(
        f"MQTT broker {mqtt_host}:{mqtt_port}",
        lambda: client.connect(mqtt_host, mqtt_port, keepalive=60),
    )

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
