"""Producer runner: pumps events to Kafka at a configurable rate."""

from __future__ import annotations

import json
import random
import signal
import time
from typing import Any

from confluent_kafka import Producer
from faker import Faker
from loguru import logger

from streaming.producer.events import ProductCatalog, generate_event


def _delivery_report(err: Any, msg: Any) -> None:
    if err is not None:
        logger.error("delivery failed: {}", err)


def run_producer(
    bootstrap_servers: str,
    topic: str,
    rate_per_second: int,
    *,
    seed: int | None = None,
) -> None:
    """Run forever, generating `rate_per_second` events per second.

    Polls Kafka every 1k events to push deliveries through. Caught signals
    flush in-flight messages before exiting.
    """
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    catalog = ProductCatalog(seed=seed)
    rng = random.Random(seed)
    faker = Faker()

    sleep_per_event = 1.0 / rate_per_second
    sent = 0
    stopped = {"flag": False}

    def _shutdown(*_: object) -> None:
        logger.info("producer shutdown signal received; flushing")
        stopped["flag"] = True

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    logger.info("producer started: {} events/s -> {}@{}", rate_per_second, topic, bootstrap_servers)
    try:
        while not stopped["flag"]:
            event = generate_event(catalog, rng=rng, faker=faker)
            producer.produce(
                topic,
                key=event["product_id"],
                value=json.dumps(event),
                callback=_delivery_report,
            )
            sent += 1
            if sent % 1000 == 0:
                producer.poll(0)
                logger.info("producer: {} events sent so far", sent)
            time.sleep(sleep_per_event)
    finally:
        producer.flush(10)
        logger.success("producer flushed {} total events", sent)
