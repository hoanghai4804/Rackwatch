# Rackwatch – Design document

Real-time server room monitoring with IoT sensors.
Streaming Data Processing, M2, Université Paris Cité.

## 1. Use case

A small data center is monitored by temperature/humidity sensors on its racks. The IT operations
team must see an alert **in less than one minute** when a rack overheats or when humidity leaves its
safe range. In this project the sensors are simulated, but the rest of the pipeline is what a real
deployment would run.

| Alert | Rule (per sensor, per 1-minute window) | Reason |
|---|---|---|
| Temperature | `max(temperature) > 30 °C` | One hot reading is already a real danger signal |
| Humidity | `avg(humidity) > 70 %` or `< 20 %` | Humidity changes slowly; the average ignores sensor noise |

## 2. Architecture

```
┌──────────────┐  JSON, key = sensor_id   ┌──────────────────────┐
│ producer     │ ───────────────────────▶ │ Kafka (KRaft, 1 node)│
│ 8 sensors,   │                          │ topic "sensors"      │
│ 1 msg/s each │                          │ 3 partitions         │
└──────────────┘                          └──────────┬───────────┘
                                                     │ readStream (offsets in checkpoint)
                                                     ▼
                                  ┌───────────────────────────────────────┐
                                  │ Spark Structured Streaming            │
                                  │ parse JSON → watermark 2 min →        │
                                  │ dropDuplicates(sensor_id, event_time) │
                                  │ → 1-min window per sensor → alerts    │
                                  │ update mode, trigger 10 s, checkpoint │
                                  └──────────────────┬────────────────────┘
                                                     │ foreachBatch + clickhouse-connect
                                                     ▼
┌──────────────┐  SQL ... FINAL, every 5 s ┌──────────────────────────────┐
│ Grafana      │ ◀──────────────────────── │ ClickHouse                   │
│ 3 panels     │                           │ iot.sensor_agg_1m            │
└──────────────┘                           │ ReplacingMergeTree(updated_at)│
                                           └──────────────────────────────┘
```

All five components run as containers with Docker Compose (`docker compose up -d --build`).

| Service | Image | Role |
|---|---|---|
| kafka | `apache/kafka:4.3.2` | Durable, replayable log of sensor readings |
| producer | `python:3.13-slim` + `confluent-kafka 2.16.1` | Sensor simulator |
| spark | `apache/spark:3.5.6-python3` + `pyspark 3.5.6` + `clickhouse-connect 0.8.18` | Stream processing |
| clickhouse | `clickhouse/clickhouse-server:25.8` (LTS) | Storage of the aggregates |
| grafana | `grafana/grafana:11.6.0` + `grafana-clickhouse-datasource 4.25.0` | Dashboard |

### Technology choices

- **Kafka** decouples the sensors from the processing. Messages are kept on disk (retention-based, not
  consumption-based), so a consumer that is down or restarted can re-read them from any offset. KRaft mode
  removes ZooKeeper; one node is enough locally.
- **Spark Structured Streaming** provides event-time windows, watermarks, stateful deduplication and
  checkpointing, which are exactly the guarantees this use case needs. It was also used in the course.
- **ClickHouse** is a column store built for time-series aggregations. Its `ReplacingMergeTree` engine
  makes upserts trivial: insert a new version of a row and the old one is discarded. That makes the sink
  idempotent without any transaction.
- **Grafana** has an official ClickHouse plugin and auto-refreshing dashboards. Datasource and dashboard
  are provisioned from files, so the dashboard exists as soon as the container starts.
- **foreachBatch + clickhouse-connect** instead of a JVM Spark–ClickHouse connector: no jar/Scala version
  conflicts, and the code is a few lines of Python. Each micro-batch only holds a few rows (see §7.2), so
  collecting it on the driver is fine.

## 3. Data model

### 3.1 Kafka message

- Topic `sensors`, **3 partitions**, replication factor 1 (single broker). Created by the producer with
  `make_topic()`; automatic topic creation is disabled on the broker.
- **Key = `sensor_id`**. Kafka chooses the partition from the key hash, so all readings of a sensor go to the
  same partition and keep their order.
- **Value = JSON**:

```json
{"sensor_id": "s-03", "rack": "R2", "temperature": 21.61, "humidity": 41.4,
 "event_time": "2026-12-07T15:46:16Z"}
```

| Field | Type | Description |
|---|---|---|
| `sensor_id` | string | `s-01` … `s-08` (also the message key) |
| `rack` | string | `R1` … `R4`, two sensors per rack |
| `temperature` | double | °C. Baseline 21–24.5 °C, +10 °C during an overheat episode |
| `humidity` | double | % relative humidity. Baseline ~45 %, +30 % during a humidity episode |
| `event_time` | ISO-8601 UTC, whole second | When the sensor **measured** (event time), not when Kafka or Spark received it |

Each sensor measures once per second, so `(sensor_id, event_time)` uniquely identifies a reading. This
pair is the deduplication key.

**Simulated incidents.** The producer follows a fixed 3-minute cycle so that the demo always shows alerts:
minute 1, one rack is overheated (rotating R1 → R4); minute 3, another rack is humid. Each episode lasts
exactly one 1-minute window.

### 3.2 ClickHouse table

```sql
CREATE TABLE iot.sensor_agg_1m (
    window_start    DateTime('UTC'),
    window_end      DateTime('UTC'),
    sensor_id       String,
    rack            String,
    avg_temperature Float64,
    max_temperature Float64,
    avg_humidity    Float64,
    max_humidity    Float64,
    n_events        UInt32,          -- distinct readings in the window (60 when complete)
    temp_alert      UInt8,
    humidity_alert  UInt8,
    updated_at      DateTime64(3, 'UTC')   -- write time, used as row version
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (sensor_id, window_start);
```

- One logical row per sensor and per minute: the `ORDER BY` key.
- Spark may write the same window several times (§4). `ReplacingMergeTree` keeps only the row with the
  highest `updated_at` for each key.
- Old versions are removed asynchronously by background merges. All dashboard queries use **`FINAL`**,
  which applies the replacement at read time, so the result is always one row per key.

## 4. Processing logic (`spark/streaming_job.py`)

One streaming query:

| Step | Operation | Why |
|---|---|---|
| 1 | `readStream.format("kafka")`, `subscribe=sensors`, `startingOffsets=earliest` | Read the whole log on the first start; afterwards offsets come from the checkpoint |
| 2 | `from_json(value, schema)`, keep rows with a `sensor_id` | Typed columns (`StructType`); malformed messages are dropped |
| 3 | `withWatermark("event_time", "2 minutes")` | Accept events up to 2 min late, then finalise windows and free their state |
| 4 | `dropDuplicates(["sensor_id", "event_time"])` | A reading sent twice is counted once. The watermark bounds this state |
| 5 | `groupBy(window("event_time", "1 minute"), "sensor_id", "rack")` | Tumbling 1-minute windows per sensor (size = slide = 1 min) |
| 6 | `avg`/`max` of temperature and humidity, `count` → `n_events` | Window statistics |
| 7 | `temp_alert`, `humidity_alert` columns | Alert rules of §1 |
| 8 | `outputMode("update")`, `trigger(processingTime="10 seconds")` | Every 10 s, emit only the windows that changed, including the open one |
| 9 | `foreachBatch(write_to_clickhouse)` | Add `updated_at`, insert into `iot.sensor_agg_1m` |
| 10 | `checkpointLocation=/checkpoints/agg` (Docker volume) | Offsets, state and committed batches survive a crash |

**Why update mode and not append mode.** In append mode a window is written only once, when the watermark
has passed its end: about 3 minutes after the window starts (1 min window + 2 min watermark). That breaks
the < 1 minute requirement. In update mode the current window is written every 10 seconds, so an alert is
visible as soon as the first hot reading has been processed. The price is that a window is written
several times; the `ReplacingMergeTree` sink turns these writes into upserts.

**Measured alert latency:** the first hot reading of an overheat episode (event time 16:06:00) was in
ClickHouse with `temp_alert = 1` **11 s** later. Adding at most 5 s of Grafana refresh, the alert is on
screen in **less than 20 s**.

## 5. Visualisation

Grafana dashboard *Server Room* (home page after login), auto-refresh every 5 s, last 30 minutes:

1. **Max temperature per sensor**, with a red threshold line at 30 °C.
2. **Average humidity per sensor**, with threshold lines at 20 % and 70 %.
3. **Alerts table**: the windows with `temp_alert = 1` or `humidity_alert = 1`, newest first.

The point of the current minute changes every refresh (the open window is re-written every 10 s). It stops
changing when the window is final (§7.1).

## 6. How to run and test

```bash
docker compose up -d --build      # whole pipeline
```

Each component was tested on its own, in this order:

| Component | Test | Expected result |
|---|---|---|
| Kafka | `kafka-topics.sh --describe --topic sensors` | `PartitionCount: 3` |
| Producer | `kafka-console-consumer.sh --topic sensors --max-messages 10` with the key printed | JSON readings; one sensor always in the same partition |
| ClickHouse | Insert two rows with the same `(sensor_id, window_start)` and different `updated_at` | 2 rows without `FINAL`, 1 row (the latest) with `FINAL` |
| Spark (console sink first) | `docker compose logs -f spark` | No exception; complete windows have `n_events = 60`; the open window is printed again with a growing `n_events` |
| Spark → ClickHouse | `SELECT ... FROM iot.sensor_agg_1m FINAL` | One row per sensor per minute; `temp_alert = 1` during overheat minutes, `humidity_alert = 1` during humid minutes |
| Grafana | Open http://localhost:3000 | 8 series per chart, alerts in the table, refresh every 5 s |

### Fault injection

**Live demo: duplicate message.** `docker compose exec producer python /scripts/send_duplicate.py s-03`
reads the next real reading of `s-03` and produces the same key and value twice more. Observed result:

```
Offset:4544  {"sensor_id": "s-03", ..., "event_time": "2026-12-07T15:46:16Z"}   original
Offset:4546  {"sensor_id": "s-03", ..., "event_time": "2026-12-07T15:46:16Z"}   copy 1
Offset:4547  {"sensor_id": "s-03", ..., "event_time": "2026-12-07T15:46:16Z"}   copy 2
```

Kafka stores the three copies (the idempotent producer only removes duplicates caused by its own
retries, not a second `produce()` call). After the window closed, `n_events` for `s-03` at 15:46 was
**60**, the same as for the 7 other sensors: Spark dropped the two copies.

**Backup scenario (recorded video): crash and restart of Spark.** `docker compose kill spark`, wait
41 s, `docker compose start spark`. The batch numbers continue (4, 5, 6 … instead of restarting at 0), the
first batch after the restart catches up with the backlog, and the window covering the outage still has
`n_events = 60` for all 8 sensors: nothing lost, nothing counted twice.

## 7. The three questions

### 7.1 When is a result final?

- All computations use **event time**, the time the sensor measured.
- The **watermark** is the highest event time seen so far minus 2 minutes. A window `[t, t+1 min)` is
  final when the watermark passes `t + 1 min`, i.e. about 3 minutes after `t`. Spark then drops its state
  and will never emit it again.
- Before that, results are **provisional**: update mode re-emits the open window every 10 s with more
  readings, and ClickHouse replaces the previous version. The dashboard always shows the latest version.
- **Late data:** an event up to 2 minutes late is added to its window, which is updated again. An event
  more than 2 minutes late (e.g. 10 minutes) is **dropped**: its window is already final. Keeping such
  events would need a larger watermark, which means more state and later final results.
- **Why 2 minutes:** sensors and servers are on the same LAN, so normal lateness is well below a second.
  2 minutes tolerates a short network or broker outage while keeping the state small. It does not delay
  alerts, which come from update mode.
- If Spark itself is down, the watermark does not move (it only advances with the events Spark sees), so
  the backlog read after a restart is not considered late.

### 7.2 How big is the system?

- **Throughput:** 8 sensors × 1 message/s = 8 msg/s, about 120 bytes each ≈ 1 KB/s ≈ 80 MB/day in Kafka
  (bounded by the 7-day default retention). After a crash, the first batch reads the whole backlog
  (e.g. 41 s × 8 = 328 messages), which is still tiny.
- **State** (in the checkpoint), bounded by the watermark:
  - aggregation: 8 sensors × ~3 open windows (current window + 2 min of lateness) ≈ 24 partial aggregates;
  - deduplication: 8 sensors × ~120 seconds ≈ 960 keys.
  Without a watermark both would grow forever.
- **Output:** each 10 s batch writes about 8 rows (the windows that changed). The table grows by
  8 × 1 440 = 11 520 rows per day.
- **Resources:** the whole stack uses about 2.3 GB of RAM (Kafka ~720 MB, ClickHouse ~770 MB,
  Spark ~700 MB, Grafana ~120 MB, producer ~15 MB).
- **Scaling up** (e.g. thousands of sensors): increase the number of partitions (the maximum read
  parallelism of Spark), run Spark on a cluster, and replace the driver-side `collect()` by a parallel
  JDBC writer. Kafka and ClickHouse handle far higher rates than this.

### 7.3 What if it runs twice?

- **Replay from the log:** Kafka keeps the messages after they are read. Spark stores in its checkpoint the
  offsets each batch will read (before processing) and the batches it has committed (after writing).
- **Crash during a batch:** on restart, Spark re-runs the uncommitted batch with **the same offsets**.
  The sink therefore receives some rows twice (at-least-once delivery).
- **Idempotent writes:** a window is identified by `(sensor_id, window_start)`. Writing it again only
  produces a newer version of the same row, so `ReplacingMergeTree` + `FINAL` show it once.
- **Duplicates from the source:** a message sent twice by the producer is a different Kafka record with
  the same content. `dropDuplicates(sensor_id, event_time)` removes it before counting. ClickHouse could
  not fix this alone, because the duplicate would already be inside `n_events`.
- **Result:** at-least-once processing + deduplication + idempotent sink = **effectively exactly-once**
  results. Deleting the checkpoint is also safe: Spark re-reads Kafka from the beginning and rewrites the
  same rows with newer `updated_at` values.

## 8. Privacy

- The data are environmental measurements (temperature, humidity, rack location). They contain **no
  personal data**, so the GDPR does not apply to them as such.
- In a real data center, two links would make them sensitive: rack → customer (colocation contracts,
  commercially confidential) and alert → on-call operator (personal data). Neither is stored in this
  pipeline. If added, they should live in a separate table with restricted access.
- No secret in the repository: ClickHouse and Grafana passwords come from environment variables and can be
  set in a `.env` file excluded by `.gitignore`. Grafana requires a login (anonymous access disabled).
- All data stay inside the local Docker network; nothing is sent to an external service.

## 9. Limitations

- Single Kafka broker, replication factor 1: losing the disk loses the data. Production would use at least
  3 brokers and replication factor 3.
- Events more than 2 minutes late are dropped from the aggregates and are not kept anywhere else.
- Alerts are displayed on a dashboard only; there is no notification (e-mail, chat).
- Humidity alerts use the window average: a short episode, or one spread over two windows, may not raise
  an alert.
