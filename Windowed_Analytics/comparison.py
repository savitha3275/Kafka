from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, sum as _sum,
    to_timestamp, when
)
from pyspark.sql.types import StructType, StringType, IntegerType
from pyspark.sql.functions import session_window

spark = SparkSession.builder \
    .appName("Window-Comparison") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schema
EVENT_SCHEMA = StructType() \
    .add("event_id", StringType()) \
    .add("user_id", StringType()) \
    .add("action", StringType()) \
    .add("content_id", StringType()) \
    .add("show_id", StringType()) \
    .add("device", StringType()) \
    .add("country", StringType()) \
    .add("timestamp", StringType()) \
    .add("duration_seconds", IntegerType()) \
    .add("session_id", StringType())

# Kafka
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "fluxcart-broker-1:9092") \
    .option("subscribe", "streaming.user.interactions") \
    .load()

events = raw \
    .select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e")) \
    .select("e.*") \
    .withColumn("event_time", to_timestamp(col("timestamp"))) \
    .withColumn(
        "engagement_score",
        when(col("action") == "play", 1)
        .when(col("action") == "complete", 3)
        .when(col("action") == "like", 5)
        .when(col("action") == "share", 7)
        .when(col("action") == "skip", -1)
        .otherwise(0)
    )

# Tumbling
tumbling = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(window(col("event_time"), "5 minutes")) \
    .agg(_sum("engagement_score").alias("engagement"))

# Sliding
sliding = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(window(col("event_time"), "10 minutes", "2 minutes")) \
    .agg(_sum("engagement_score").alias("engagement"))

# Session
session = events \
    .withWatermark("event_time", "30 minutes") \
    .groupBy(
        session_window(col("event_time"), "15 minutes"),
        col("user_id")
    ) \
    .agg(_sum("engagement_score").alias("engagement"))

# 👉 Run ONE at a time (comment others)

query = tumbling.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", "/tmp/checkpoints/compare/") \
    .start()

spark.streams.awaitAnyTermination()