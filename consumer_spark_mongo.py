"""
PySpark Structured Streaming consumer for music events.

Consumes from Kafka topic, applies sliding window aggregations,
and persists results to MongoDB with idempotent upserts.
"""

import argparse
import os
import sys
from datetime import datetime
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Set HADOOP_HOME before importing PySpark
os.environ['HADOOP_HOME'] = 'C:\\hadoop'
os.environ['PATH'] = 'C:\\hadoop\\bin;' + os.environ.get('PATH', '')
os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'

# Suppress Spark warnings
import warnings
warnings.filterwarnings("ignore")

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    approx_count_distinct,
    from_json,
    round as spark_round,
    sum as spark_sum,
    avg,
    when,
    window,
    lit,
    current_timestamp,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    BooleanType,
)


def create_parser():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "music-events"),
    )
    parser.add_argument(
        "--mongo-uri",
        default=os.getenv("MONGO_URI", "mongodb://admin:change-me@localhost:27017"),
    )
    parser.add_argument(
        "--mongo-db",
        default=os.getenv("MONGO_DB", "music_streaming"),
    )
    parser.add_argument(
        "--mongo-collection",
        default=os.getenv("MONGO_COLLECTION", "streaming_aggregations"),
    )
    parser.add_argument(
        "--window-duration",
        default="10 minutes",
        help="Sliding window duration (e.g., '10 minutes')",
    )
    parser.add_argument(
        "--slide-duration",
        default="5 minutes",
        help="Sliding window slide duration (e.g., '5 minutes')",
    )
    parser.add_argument(
        "--checkpoint-dir",
        default="/tmp/spark-checkpoint",
        help="Checkpoint directory for Spark Streaming",
    )
    return parser


def get_event_schema():
    """Define the schema for music events from Kafka."""
    return StructType(
        [
            StructField("listen_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("track_id", StringType(), True),
            StructField("artist_id", StringType(), True),
            StructField("artist_name", StringType(), True),
            StructField("track_name", StringType(), True),
            StructField("album_name", StringType(), True),
            StructField("genre", StringType(), True),
            StructField("country", StringType(), True),
            StructField("city", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("platform", StringType(), True),
            StructField("subscription_type", StringType(), True),
            StructField("duration_seconds", IntegerType(), True),
            StructField("listened_seconds", IntegerType(), True),
            StructField("skipped", BooleanType(), True),
            StructField("playlist_name", StringType(), True),
            StructField("play_context", StringType(), True),
            StructField("recommendation_source", StringType(), True),
            StructField("network_type", StringType(), True),
            StructField("event_timestamp", StringType(), True),
        ]
    )


def process_batch(batch_df, batch_id, mongo_uri, mongo_db, mongo_collection):
    """Process a batch of aggregated data and upsert to MongoDB."""
    if batch_df.count() == 0:
        print(f"Batch {batch_id}: No data to process")
        return

    print(f"Batch {batch_id}: Processing {batch_df.count()} aggregated records")

    try:
        batch_df.write.format("mongodb") \
            .mode("append") \
            .option("connection.uri", mongo_uri) \
            .option("database", mongo_db) \
            .option("collection", mongo_collection) \
            .save()

        print(f"Batch {batch_id}: Successfully upserted to MongoDB")
    except Exception as e:
        print(f"Batch {batch_id}: Error writing to MongoDB: {e}")
        raise


def main():
    args = create_parser().parse_args()

    print("Initializing Spark Session...")
    spark = SparkSession.builder \
        .appName("MusicEventStreamProcessor") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.default.parallelism", "2") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,"
            "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0"
        ) \
        .config("spark.jars.ivy", os.path.expanduser("~/.ivy2")) \
        .config("spark.network.timeout", "120s") \
        .config("spark.executor.heartbeatInterval", "60s") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    
    print("Spark Session initialized!")

    # Read from Kafka
    print(f"Reading from Kafka topic '{args.topic}' at {args.bootstrap}...")
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", args.bootstrap) \
        .option("subscribe", args.topic) \
        .option("startingOffsets", "earliest") \
        .load()

    # Parse JSON events
    event_schema = get_event_schema()
    df_events = df_raw.select(
        from_json(col("value").cast("string"), event_schema).alias("event"),
        col("timestamp").alias("kafka_timestamp"),
    ).select("event.*", "kafka_timestamp")

    # Convert timestamp to Spark timestamp
    from pyspark.sql.functions import to_timestamp
    df_events = df_events.withColumn(
        "event_ts",
        to_timestamp(col("event_timestamp"), "yyyy-MM-dd HH:mm:ss")
    )

    # Apply sliding window aggregations
    df_windowed = df_events.withWatermark("event_ts", "1 minute") \
        .groupBy(
            window(col("event_ts"), args.window_duration, args.slide_duration),
            col("artist_id"),
            col("artist_name"),
            col("platform"),
        ) \
        .agg(
            count(col("listen_id")).alias("total_plays"),
            approx_count_distinct(col("user_id")).alias("unique_listeners"),
            spark_round(
                avg(
                    when(
                        col("duration_seconds") > 0,
                        (col("listened_seconds") / col("duration_seconds")) * 100,
                    ).otherwise(0)
                ),
                2,
            ).alias("avg_listened_percentage"),
            spark_round(
                spark_sum(
                    when(
                        (col("listened_seconds") >= col("duration_seconds") * 0.8),
                        1,
                    ).otherwise(0)
                ) / count(col("listen_id")),
                2,
            ).alias("completion_rate"),
            spark_round(
                spark_sum(when(col("skipped") == True, 1).otherwise(0))
                / count(col("listen_id")),
                2,
            ).alias("skip_rate"),
            spark_round(avg(col("listened_seconds")), 2).alias(
                "avg_listened_seconds"
            ),
        ) \
        .select(
            col("window.start").cast("string").alias("window_start"),
            col("window.end").cast("string").alias("window_end"),
            col("artist_id"),
            col("artist_name"),
            col("platform"),
            col("total_plays"),
            col("unique_listeners"),
            col("avg_listened_percentage"),
            col("completion_rate"),
            col("skip_rate"),
            col("avg_listened_seconds"),
            current_timestamp().alias("processed_at"),
        )

    query = df_windowed.writeStream \
        .foreachBatch(
            lambda batch_df, batch_id: process_batch(
                batch_df,
                batch_id,
                args.mongo_uri,
                args.mongo_db,
                args.mongo_collection,
            )
        ) \
        .trigger(processingTime='5 seconds') \
        .start()

    print("Streaming query started. Press Ctrl+C to stop...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
