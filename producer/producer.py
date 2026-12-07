import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# Inside Docker the broker is kafka:29092; from WSL it is localhost:9092
config = {"bootstrap.servers": os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")}
TOPIC = "sensors"

# 8 sensors on 4 racks: s-01, s-02 -> R1 ; s-03, s-04 -> R2 ; ...
SENSORS = {f"s-0{i}": f"R{(i + 1) // 2}" for i in range(1, 9)}
RACKS = ["R1", "R2", "R3", "R4"]

# Fixed schedule (not random) so the demo always shows both alerts. Every 3-minute cycle:
#   minute 1 -> one rack heats up by +10 °C          (temperature alert, > 30 °C)
#   minute 3 -> another rack gets humid, +30 % RH    (humidity alert, average > 70 %)
# 180 s is a multiple of 60 s, so each episode fills exactly one 1-minute window.
CYCLE_S = 180
EPISODE_S = 60
OVERHEAT_DELTA = 10.0
HUMID_DELTA = 30.0


def make_topic(name, partitions=1):
    admin = AdminClient(config)
    try:
        admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])[name].result()
        print(f"topic {name} created with {partitions} partitions")
    except Exception as e:
        # Re-running the producer must not fail because the topic already exists
        if "TOPIC_ALREADY_EXISTS" not in str(e):
            raise


def delivered(err, msg):
    if err is not None:
        print("✗ failed:", err)
    else:
        print(f"✓ stored in {msg.topic()} [{msg.partition()}] @ offset {msg.offset()} "
              f"key={msg.key().decode()} value={msg.value().decode()}")


def overheated_rack(tick):
    # Which rack is overheating at this second (None most of the time); rotates R1 -> R4
    if tick % CYCLE_S < EPISODE_S:
        return RACKS[(tick // CYCLE_S) % len(RACKS)]
    return None


def humid_rack(tick):
    # Humidity episode in the last minute of the cycle, on a different rack than the overheat
    if tick % CYCLE_S >= CYCLE_S - EPISODE_S:
        return RACKS[(tick // CYCLE_S + 2) % len(RACKS)]
    return None


def read_sensor(sensor_id, rack, tick):
    # Each sensor has its own stable baseline (21–24.5 °C) plus small noise
    base = 21.0 + 0.5 * (int(sensor_id[-1]) - 1)
    temperature = base + random.gauss(0, 0.3)
    if rack == overheated_rack(tick):
        temperature += OVERHEAT_DELTA
    humidity = 45.0 + random.gauss(0, 1.5)
    if rack == humid_rack(tick):
        humidity += HUMID_DELTA
    return {
        "sensor_id": sensor_id,
        "rack": rack,
        "temperature": round(temperature, 2),
        "humidity": round(humidity, 1),
        # Event time = when the sensor measured, truncated to the second (ISO-8601 UTC)
        "event_time": datetime.fromtimestamp(tick, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


if __name__ == "__main__":
    # `docker compose stop` sends SIGTERM: exit through `finally` so flush() still runs
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    make_topic(TOPIC, partitions=3)
    # Idempotent producer: broker drops duplicates caused by internal retries
    p = Producer({**config, "enable.idempotence": True})

    tick = int(time.time())
    try:
        while True:
            for sensor_id, rack in SENSORS.items():
                record = read_sensor(sensor_id, rack, tick)
                # Key = sensor_id -> same partition for a sensor -> per-sensor ordering
                p.produce(TOPIC, key=sensor_id, value=json.dumps(record), callback=delivered)
            p.poll(0)  # serve delivery callbacks without blocking
            # Exactly one reading per sensor per second: no gap and no repeated event_time
            tick += 1
            time.sleep(max(0, tick - time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        p.flush()  # wait until the broker has confirmed every message
