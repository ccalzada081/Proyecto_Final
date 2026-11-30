"""
PySpark Structured Streaming consumer for music-events.

Consumes JSON records from Kafka and persists windowed streaming metrics to
MongoDB through the MongoDB Spark connector and foreachBatch.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pymongo import ASCENDING, MongoClient, UpdateOne


EVENT_SCHEMA = StructType([
    StructField("listen_id", StringType()),
    StructField("user_id", StringType()),
    StructField("track_id", StringType()),
    StructField("artist_id", StringType()),
    StructField("artist_name", StringType()),
    StructField("track_name", StringType()),
    StructField("album_name", StringType()),
    StructField("genre", StringType()),
    StructField("country", StringType()),
    StructField("city", StringType()),
    StructField("device_type", StringType()),
    StructField("platform", StringType()),
    StructField("subscription_type", StringType()),
    StructField("duration_seconds", IntegerType()),
    StructField("listened_seconds", IntegerType()),
    StructField("skipped", BooleanType()),
    StructField("playlist_name", StringType()),
    StructField("play_context", StringType()),
    StructField("recommendation_source", StringType()),
    StructField("network_type", StringType()),
    StructField("event_timestamp", StringType()),
])


def mongo_uri():
    return os.getenv(
        "MONGO_URI",
        "mongodb://admin:change-me@localhost:27017/"
        "music_streaming?authSource=admin",
    )


def mongo_database():
    return os.getenv("MONGO_DATABASE", "music_streaming")


def mongo_collection():
    return os.getenv("MONGO_COLLECTION", "artist_metrics")


def save_metrics_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    uri = mongo_uri()
    database_name = mongo_database()
    collection_name = mongo_collection()

    client = MongoClient(uri)
    collection = client[database_name][collection_name]
    collection.create_index(
        [
            ("window_start", ASCENDING),
            ("window_end", ASCENDING),
            ("artist_id", ASCENDING),
            ("platform", ASCENDING),
        ],
        name="metrics_identity",
        unique=True,
    )

    documents = batch_df.collect()
    operations = []
    for row in documents:
        document = row.asDict(recursive=True)
        document["_id"] = {
            "window_start": document["window_start"].isoformat(),
            "window_end": document["window_end"].isoformat(),
            "artist_id": document["artist_id"],
            "platform": document["platform"],
        }
        document["batch_id"] = batch_id
        operations.append(
            UpdateOne(
                {"_id": document["_id"]},
                {"$set": document},
                upsert=True,
            )
        )

    if operations:
        collection.bulk_write(operations, ordered=False)
    client.close()


def main():
    spark = (
        SparkSession.builder
        .appName("MusicStructuredStreaming")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "music-events")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    events = (
        raw.select(
            F.from_json(
                F.col("value").cast("string"),
                EVENT_SCHEMA,
            ).alias("event")
        )
        .select("event.*")
        .withColumn(
            "event_timestamp",
            F.to_timestamp("event_timestamp"),
        )
        .withColumn(
            "listened_percentage",
            F.round(
                F.col("listened_seconds")
                / F.col("duration_seconds")
                * 100,
                2,
            ),
        )
        .withColumn(
            "completed_listen",
            F.when(
                F.col("listened_percentage") >= 80,
                True,
            ).otherwise(False),
        )
        .filter(
            F.col("duration_seconds").isNotNull()
            & (F.col("duration_seconds") > 0)
        )
        .filter(
            F.col("listened_seconds").isNotNull()
            & (F.col("listened_seconds") >= 0)
            & (F.col("listened_seconds") <= F.col("duration_seconds"))
        )
        .filter(F.col("event_timestamp").isNotNull())
        .dropDuplicates(["listen_id"])
        .withWatermark("event_timestamp", "10 minutes")
    )

    metrics = (
        events.groupBy(
            F.window(
                "event_timestamp",
                "10 minutes",
                "5 minutes",
            ),
            "artist_id",
            "artist_name",
            "genre",
            "platform",
        )
        .agg(
            F.count("*").alias("total_listens"),
            F.countDistinct("user_id").alias("unique_users"),
            F.round(F.avg("listened_percentage"), 2).alias(
                "avg_listened_percentage"
            ),
            F.round(F.avg(F.col("completed_listen").cast("double")) * 100, 2).alias(
                "completion_rate"
            ),
            F.round(F.avg(F.col("skipped").cast("double")) * 100, 2).alias(
                "skip_rate"
            ),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "artist_id",
            "artist_name",
            "genre",
            "platform",
            "total_listens",
            "unique_users",
            "avg_listened_percentage",
            "completion_rate",
            "skip_rate",
        )
    )

    query = (
        metrics.writeStream
        .queryName("music_artist_metrics")
        .foreachBatch(save_metrics_batch)
        .outputMode("update")
        .trigger(processingTime="10 seconds")
        .option(
            "checkpointLocation",
            os.getenv("SPARK_CHECKPOINT_LOCATION", "./checkpoints/music_stream"),
        )
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
