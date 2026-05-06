"""Consumer: Spark Structured Streaming aggregations."""

from streaming.consumer.transforms import (
    EVENT_SCHEMA,
    aggregate_conversion_funnel,
    aggregate_top_products,
    detect_refund_anomalies,
)

__all__ = [
    "EVENT_SCHEMA",
    "aggregate_conversion_funnel",
    "aggregate_top_products",
    "detect_refund_anomalies",
]
