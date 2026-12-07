"""Fault injection for the demo: re-send a real sensor reading twice.

Usage (inside the producer container):
    docker compose exec producer python /scripts/send_duplicate.py [sensor_id]
"""
import os
import sys
import time

from confluent_kafka import Consumer, Producer

config = {"bootstrap.servers": os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")}
TOPIC = "sensors"
SENSOR = sys.argv[1] if len(sys.argv) > 1 else "s-03"


def delivered(err, msg):
    if err is not None:
        print("✗ failed:", err)
    else:
        print(f"✓ duplicate stored in {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


if __name__ == "__main__":
    # 1. Catch the next real reading of SENSOR. A fresh group + "latest" = only new messages.
    c = Consumer({**config, "group.id": f"duplicate-{time.time()}", "auto.offset.reset": "latest"})
    c.subscribe([TOPIC])
    original = None
    while original is None:
        msg = c.poll(1.0)
        if msg is not None and msg.error() is None and msg.key().decode() == SENSOR:
            original = msg
    c.close()
    print(f"original reading in {TOPIC} [{original.partition()}] @ offset {original.offset()}:")
    print("   ", original.value().decode())

    # 2. Send exactly the same key + value twice, like a buggy sensor gateway would.
    # Kafka accepts both: idempotence only removes duplicates caused by the client's own retries.
    p = Producer(config)
    for _ in range(2):
        p.produce(TOPIC, key=original.key(), value=original.value(), callback=delivered)
    p.flush()

    # 3. What to check: this window must still count 60 readings, not 62
    print(f"\nKafka now holds 3 copies of this reading. Check in ClickHouse in ~20 s:")
    print(f"  SELECT window_start, sensor_id, n_events FROM iot.sensor_agg_1m FINAL "
          f"WHERE sensor_id = '{SENSOR}' ORDER BY window_start DESC LIMIT 3")
