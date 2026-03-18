from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    countDistinct, to_timestamp, when, lit, round as _round
)
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Trend-Detector") \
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

# Kafka source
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

# Sliding window
rolling_engagement = events \
    .withWatermark("event_time", "15 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes", "2 minutes")
    ) \
    .agg(
        count("*").alias("event_count"),
        countDistinct("user_id").alias("unique_users"),
        avg("engagement_score").alias("avg_engagement"),
        count(when(col("action") == "skip", 1)).alias("skip_count"),
        count(when(col("action") == "play", 1)).alias("play_count"),
    ) \
    .withColumn(
        "skip_rate",
        _round(col("skip_count") / col("event_count") * 100, 1)
    ) \
    .withColumn(
        "events_per_minute",
        _round(col("event_count") / lit(10), 1)
    ) \
    .withColumn(
        "alert",
        when(col("skip_rate") > 20, "HIGH_SKIP")
        .when(col("events_per_minute") < 5, "LOW_TRAFFIC")
        .when(col("avg_engagement") < 1, "LOW_ENGAGEMENT")
        .otherwise("NORMAL")
    )

q = rolling_engagement.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("trend_detection") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/trend/") \
    .start()

spark.streams.awaitAnyTermination()