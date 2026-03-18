from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    min as _min, max as _max, countDistinct, to_timestamp,
    when, lit, round as _round
)
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Windowed-Dashboard") \
    .config("spark.sql.shuffle.partitions", "6") \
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
    .option("startingOffsets", "latest") \
    .load()

# Parse data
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

# Metric 1: Events per minute
events_per_minute = events \
    .withWatermark("event_time", "5 minutes") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("action")
    ) \
    .agg(
        count("*").alias("event_count"),
        countDistinct("user_id").alias("unique_users"),
    )

# Metric 2: Show engagement
show_engagement = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("show_id")
    ) \
    .agg(
        count("*").alias("total_events"),
        countDistinct("user_id").alias("unique_viewers"),
        _sum("engagement_score").alias("total_engagement"),
        _round(avg("engagement_score"), 2).alias("avg_engagement"),
        count(when(col("action") == "play", 1)).alias("plays"),
        count(when(col("action") == "complete", 1)).alias("completions"),
        count(when(col("action") == "skip", 1)).alias("skips"),
    )

# Metric 3: Country activity
country_activity = events \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("country")
    ) \
    .agg(
        count("*").alias("events"),
        countDistinct("user_id").alias("users"),
    )

# Streams
q1 = events_per_minute.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("events_per_minute") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/dash-epm/") \
    .start()

q2 = show_engagement.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("show_engagement") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/dash-show/") \
    .start()

q3 = country_activity.writeStream \
    .outputMode("update") \
    .format("console") \
    .queryName("country_activity") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/dash-country/") \
    .start()

spark.streams.awaitAnyTermination()