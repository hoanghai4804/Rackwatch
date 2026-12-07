# Rackwatch

Real-time server room monitoring with simulated IoT sensors.
Final project of the *Streaming Data Processing* course (Université Paris Cité, M2).

```
producer ──▶ Kafka ──▶ Spark Structured Streaming ──▶ ClickHouse ──▶ Grafana
(8 sensors)  (topic      (watermark 2 min, dedup,       (ReplacingMergeTree)  (refresh 5 s)
             "sensors")   1-min windows, alerts)
```

An alert (rack above 30 °C, or humidity outside 20–70 %) appears on the dashboard less than 20 seconds
after it happens. The design is explained in [docs/design.md](docs/design.md).

## Requirements

- Docker with Docker Compose v2 (tested on Docker Desktop + WSL2, 8 GB RAM for WSL)
- Internet access on the first start only (images, Spark Kafka connector, Grafana plugin)

## Run

```bash
docker compose up -d --build
```

| What | Where |
|---|---|
| Grafana dashboard | http://localhost:3000 (login `admin` / `admin`) |
| Spark UI | http://localhost:4040 |
| ClickHouse HTTP | http://localhost:8123 (user `default` / `rackwatch`) |
| Kafka (from the host) | `localhost:9092` |

The first start takes a few minutes (Grafana installs its plugin, Spark downloads the Kafka connector).
Data appears on the dashboard about 1 minute after the start; a temperature or humidity alert appears
every 3 minutes.

Passwords can be changed without editing any file: create a `.env` file (ignored by git) with
`CLICKHOUSE_PASSWORD=...` and `GRAFANA_ADMIN_PASSWORD=...`.

## Fault-injection demo: duplicate message

```bash
docker compose exec producer python /scripts/send_duplicate.py s-03
```

The script re-sends a real reading of sensor `s-03` twice. Kafka stores the three copies
(three offsets are printed), but after the window closes (~1 min) ClickHouse still counts 60 readings:

```bash
docker compose exec clickhouse clickhouse-client --password rackwatch -q \
  "SELECT window_start, sensor_id, n_events FROM iot.sensor_agg_1m FINAL
   WHERE sensor_id = 's-03' ORDER BY window_start DESC LIMIT 3"
```

## Other useful commands

```bash
docker compose logs -f spark                       # one line per micro-batch (every 10 s)
docker compose kill spark; docker compose start spark   # crash + restart from the checkpoint
docker compose stop producer spark                 # pause the stream (data is kept)
docker compose down                                # stop everything (data is kept)
docker compose down -v                             # stop and delete all data (Kafka, ClickHouse, checkpoints)
```

## Repository layout

```
docker-compose.yml        5 services: kafka, producer, spark, clickhouse, grafana
producer/producer.py      sensor simulator (Kafka producer)
scripts/send_duplicate.py fault injection for the demo
spark/streaming_job.py    the streaming query
clickhouse/init.sql       database and table
grafana/                  provisioned datasource and dashboard
docs/design.md            design document
```
