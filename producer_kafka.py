"""
Kafka producer for the music streaming dataset.

Reads CSV events from Amazon S3 and publishes to Kafka topic.
"""

import argparse
import csv
import io
import json
import os
import time

import boto3
from kafka import KafkaProducer


def create_parser():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--s3-bucket",
        default=os.getenv("S3_BUCKET", "iteso-clase-14-carlos-2026"),
    )
    parser.add_argument(
        "--s3-prefix",
        default=os.getenv("S3_PREFIX", "final-project/raw/"),
    )
    parser.add_argument(
        "--pattern",
        default="music_events_*.csv",
    )
    parser.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "music-events"),
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.01,
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
    )
    parser.add_argument(
        "--loop",
        action="store_true",
    )
    return parser


def numeric_or_none(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def list_s3_files(bucket, prefix, pattern):
    """List CSV files from S3 matching pattern."""
    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)

    files = []
    for page in pages:
        if "Contents" not in page:
            continue
        for obj in page["Contents"]:
            key = obj["Key"]
            filename = key.split("/")[-1]
            if pattern.replace("*", "").replace(".csv", "") in filename:
                files.append(key)

    return sorted(files)


def read_s3_csv(bucket, key):
    """Read CSV from S3 and yield rows (streaming mode to avoid MemoryError)."""
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=key)
    
    # Stream the body in chunks to avoid loading entire file into memory
    text_stream = io.TextIOWrapper(response["Body"], encoding="utf-8")
    reader = csv.DictReader(text_stream)
    
    for row in reader:
        yield row


def main():
    args = create_parser().parse_args()

    print(f"Connecting to Kafka at {args.bootstrap}...")
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8") if value else None,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
    )
    print("Connected to Kafka!")

    sent = 0
    try:
        while True:
            print(f"Listing S3 files from s3://{args.s3_bucket}/{args.s3_prefix}...")
            csv_files = list_s3_files(args.s3_bucket, args.s3_prefix, args.pattern)

            if not csv_files:
                raise FileNotFoundError(
                    f"No CSV files found in s3://{args.s3_bucket}/{args.s3_prefix} matching {args.pattern}"
                )

            print(f"Found {len(csv_files)} CSV files")

            for csv_key in csv_files:
                filename = csv_key.split("/")[-1]
                print(f"Processing {filename}...")

                for row in read_s3_csv(args.s3_bucket, csv_key):
                    if args.limit and sent >= args.limit:
                        producer.flush()
                        print(f"Published {sent} records (reached limit).")
                        return

                    event = dict(row)
                    event["duration_seconds"] = numeric_or_none(
                        event.get("duration_seconds")
                    )
                    event["listened_seconds"] = numeric_or_none(
                        event.get("listened_seconds")
                    )
                    event["skipped"] = str(event.get("skipped", "")).lower() == "true"

                    producer.send(
                        args.topic,
                        key=event.get("listen_id"),
                        value=event,
                    )
                    sent += 1

                    if sent % 10000 == 0:
                        print(f"Published {sent} records...", flush=True)
                    if args.delay:
                        time.sleep(args.delay)

            if not args.loop:
                break

        producer.flush()
        print(f"Published {sent} records total.")
    except KeyboardInterrupt:
        print("\nInterrupted by user")
        producer.flush()
        print(f"Published {sent} records before interrupt.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
