"""Checkpoint Kafka reads and preserve the first record for each event ID."""

import os
from pathlib import Path

from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession, functions as F


def store_batch(events, topic, batch):
    # The demo has one partition. Use offset order so the first arrival wins
    # even when the original and its retry are in the same micro-batch.
    rows = batch.orderBy("offset").collect()
    if rows:
        events.bulk_write(
            [
                UpdateOne(
                    {"_id": row.event_id},
                    {"$setOnInsert": {"topic": topic, "offset": row.offset, "payload": row.payload}},
                    upsert=True,
                )
                for row in rows
            ],
            ordered=True,
        )


def main():
    topic = os.environ["KAFKA_TOPIC"]
    jars = ",".join(str(jar) for jar in sorted(Path("/opt/kafka-connector").glob("*.jar")))
    spark = (
        SparkSession.builder.appName("ksl-board-demo")
        .master("local[2]")
        .config("spark.jars", jars)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 100)
            .load()
        )
        records = (
            kafka.select("offset", F.col("value").cast("string").alias("payload"))
            .withColumn("event_id", F.get_json_object("payload", "$.event_id"))
            .where(F.col("event_id").isNotNull())
        )
        with MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000) as mongo:
            mongo.admin.command("ping")
            events = mongo[os.environ["MONGO_DATABASE"]]["events"]

            def write_batch(batch, _batch_id):
                store_batch(events, topic, batch)

            query = (
                records.writeStream.option("checkpointLocation", "/state/checkpoint")
                .trigger(processingTime="2 seconds")
                .foreachBatch(write_batch)
                .start()
            )
            try:
                query.awaitTermination()
            finally:
                if query.isActive:
                    query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
