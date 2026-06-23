"""
spark_consumer.py — PySpark Structured Streaming consumer (production path).

Reads ChangeEvent JSON records from the Kafka topic, validates them against
a strict schema, and writes each micro-batch to the configured database sink
(SQLite for dev, Snowflake for prod) via foreachBatch.

Fault tolerance:
- Checkpointing (spark.checkpoint_location) provides exactly-once offset
  tracking across restarts.
- Database sink writes are idempotent on event_id, so Spark's at-least-once
  delivery on retry never produces duplicate rows.

Usage:
    spark-submit \\
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\
        src/consumer/spark_consumer.py [dev|prod]
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.db.db_sink import get_sink
from src.models.event import ChangeEvent
from src.utils.config_loader import load_config
from src.utils.logger import get_logger

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("file_name", StringType(), False),
        StructField("old_value", StringType(), True),
        StructField("new_value", StringType(), True),
        StructField("event_type", StringType(), False),
        StructField("line_number", IntegerType(), True),
        StructField("event_timestamp", StringType(), False),
    ]
)


def build_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def create_batch_writer(db_config: dict, target: str, logger):
    """Return a foreachBatch-compatible writer function.

    Closes over a lazily-initialised DB sink (created once per driver process).
    The sink is stored in a mutable container so the inner function can update
    it on first call without relying on nonlocal rebinding.
    """

    sink_holder = {}

    def _get_or_create_sink():
        if "sink" not in sink_holder:
            sink_holder["sink"] = get_sink(db_config, target=target, logger=logger)
        return sink_holder["sink"]

    def write_batch(batch_df, epoch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return
        events = [
            ChangeEvent(
                event_id=row["event_id"],
                file_name=row["file_name"],
                old_value=row["old_value"],
                new_value=row["new_value"],
                event_type=row["event_type"],
                line_number=row["line_number"],
                event_timestamp=row["event_timestamp"],
            )
            for row in rows
        ]
        _get_or_create_sink().write(events)
        logger.info(f"[epoch {epoch_id}] wrote {len(events)} event(s) to DB.")

    return write_batch


def main(target: str = "dev") -> None:
    config = load_config()
    logger = get_logger("spark_consumer", config.get("logging"))

    spark = build_spark_session(config["spark"]["app_name"])
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config["kafka"]["bootstrap_servers"])
        .option("subscribe", config["kafka"]["topic"])
        .option("startingOffsets", config["kafka"].get("auto_offset_reset", "earliest"))
        .option("maxOffsetsPerTrigger", config["spark"].get("max_offsets_per_trigger", 1000))
        .load()
    )

    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*")

    batch_writer = create_batch_writer(config["database"], target, logger)

    query = (
        parsed_stream.writeStream.foreachBatch(batch_writer)
        .option("checkpointLocation", config["spark"]["checkpoint_location"])
        .trigger(processingTime=config["spark"]["trigger_interval"])
        .start()
    )

    logger.info("Spark Structured Streaming consumer started. Awaiting termination...")
    query.awaitTermination()


if __name__ == "__main__":
    db_target = sys.argv[1] if len(sys.argv) > 1 else "dev"
    main(target=db_target)
