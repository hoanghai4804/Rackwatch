import os

# Load the Kafka connector when the JVM starts (same mechanism as the TDs).
# Its version must match the Spark version of the image (3.5.6).
# spark.jars.ivy: the `spark` user has no usable home dir, so tell Ivy where to cache the jars.
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 ' \
                                    '--conf spark.jars.ivy=/tmp/.ivy2 pyspark-shell'

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

BOOTSTRAP_SERVERS = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "sensors"

# Alert thresholds
TEMP_MAX = 30.0                  # °C, on the max of the window (one hot reading is enough)
HUMIDITY_MIN, HUMIDITY_MAX = 20.0, 70.0  # %, on the average of the window

# Same fields as the JSON sent by the producer
schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("rack", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("event_time", TimestampType()),
])


if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("ServerRoomMonitoring") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.shuffle.partitions", "3") \
        .getOrCreate()
    # Default is 200 shuffle partitions: far too many tasks for 8 sensors
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    # Kafka gives bytes: cast value to string, parse the JSON, drop malformed messages
    events = raw \
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data")) \
        .select("data.*") \
        .filter(F.col("sensor_id").isNotNull())

    agg = events \
        .withWatermark("event_time", "2 minutes") \
        .dropDuplicates(["sensor_id", "event_time"]) \
        .groupBy(F.window("event_time", "1 minute"), "sensor_id", "rack") \
        .agg(F.avg("temperature").alias("avg_temperature"),
             F.max("temperature").alias("max_temperature"),
             F.avg("humidity").alias("avg_humidity"),
             F.max("humidity").alias("max_humidity"),
             F.count("*").alias("n_events")) \
        .withColumn("temp_alert", (F.col("max_temperature") > TEMP_MAX).cast("int")) \
        .withColumn("humidity_alert", ((F.col("avg_humidity") > HUMIDITY_MAX) |
                                       (F.col("avg_humidity") < HUMIDITY_MIN)).cast("int")) \
        .select(F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "sensor_id", "rack",
                "avg_temperature", "max_temperature", "avg_humidity", "max_humidity",
                "n_events", "temp_alert", "humidity_alert")
    # Watermark 2 min: accept events up to 2 min late, then close the window and free its state.
    # dropDuplicates on (sensor_id, event_time): a re-sent reading is counted once;
    # event_time is in the key, so the watermark also bounds the dedup state.

    # Step 4a: console sink to check the logic (ClickHouse comes in step 4b).
    # Update mode: an open window is printed again each time it changes -> alerts in ~10 s.
    query = agg.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", 50) \
        .trigger(processingTime="10 seconds") \
        .start()

    query.awaitTermination()
