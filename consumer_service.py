"""
consumer_service.py — Lightweight consumer entrypoint (development / testing).

Reads ChangeEvents from Kafka and persists them to the configured database
sink using plain kafka-python — no Spark cluster required.

This is the recommended path for local development and end-to-end testing.
For production, use the PySpark Structured Streaming consumer:
    src/consumer/spark_consumer.py

Usage:
    python consumer_service.py          # uses 'dev' (SQLite) sink
    python consumer_service.py prod     # uses 'prod' (Snowflake) sink
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from kafka import KafkaConsumer

from src.db.db_sink import get_sink
from src.models.event import ChangeEvent
from src.utils.config_loader import load_config
from src.utils.logger import get_logger


def run_consumer(target: str = "dev") -> None:
    config = load_config()
    logger = get_logger("consumer_service", config.get("logging"))

    consumer = KafkaConsumer(
        config["kafka"]["topic"],
        bootstrap_servers=config["kafka"]["bootstrap_servers"].split(","),
        group_id=config["kafka"]["group_id"],
        auto_offset_reset=config["kafka"].get("auto_offset_reset", "earliest"),
        value_deserializer=lambda v: v.decode("utf-8"),
        enable_auto_commit=True,
    )

    sink = get_sink(config["database"], target=target, logger=logger)

    logger.info(f"Listening on topic '{config['kafka']['topic']}' (target={target})...")
    for message in consumer:
        try:
            event = ChangeEvent.from_json(message.value)
            sink.write([event])
            logger.info(f"Persisted {event.event_type} event {event.event_id}")
        except Exception as exc:
            logger.error(f"Failed to process message: {exc}")


if __name__ == "__main__":
    db_target = sys.argv[1] if len(sys.argv) > 1 else "dev"
    run_consumer(target=db_target)
