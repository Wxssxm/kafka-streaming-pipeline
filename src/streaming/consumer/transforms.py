"""Spark transformations expressed as DataFrame -> DataFrame functions.

The streaming runner passes every micro-batch through these functions and
sinks the results to Postgres. Keeping the transforms pure DataFrame
operations means they can be unit-tested with a regular batch DataFrame
without spinning up a streaming source.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("ts", TimestampType(), False),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("unit_price_eur", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("revenue_eur", DoubleType(), True),
        StructField("country", StringType(), True),
    ]
)


def aggregate_top_products(events: DataFrame, window_duration: str) -> DataFrame:
    """Top products per tumbling window by purchase count + revenue."""
    purchases = events.filter(F.col("event_type") == "purchase")
    return (
        purchases.groupBy(
            F.window(F.col("ts"), window_duration).alias("window"),
            F.col("product_id"),
            F.col("product_name"),
        )
        .agg(
            F.count("*").alias("purchases"),
            F.round(F.sum("revenue_eur"), 2).alias("revenue_eur"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "product_id",
            "product_name",
            "purchases",
            "revenue_eur",
        )
    )


def aggregate_conversion_funnel(events: DataFrame, window_duration: str) -> DataFrame:
    """Per-window counts of (page_view, add_to_cart, purchase, refund)."""
    return (
        events.groupBy(F.window(F.col("ts"), window_duration).alias("window"))
        .agg(
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias(
                "add_to_cart"
            ),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.sum(F.when(F.col("event_type") == "refund", 1).otherwise(0)).alias("refunds"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "page_views",
            "add_to_cart",
            "purchases",
            "refunds",
        )
    )


def detect_refund_anomalies(funnel: DataFrame, refund_ratio_threshold: float = 0.05) -> DataFrame:
    """Flag windows where refunds / purchases exceeds the threshold."""
    return (
        funnel.withColumn(
            "refund_ratio",
            F.when(F.col("purchases") > 0, F.col("refunds") / F.col("purchases")).otherwise(0.0),
        )
        .filter(F.col("refund_ratio") > refund_ratio_threshold)
        .select(
            F.col("window_start"),
            F.lit("refund_spike").alias("anomaly_type"),
            F.round(F.col("refund_ratio"), 4).alias("metric_value"),
            F.lit(refund_ratio_threshold).alias("threshold"),
            F.concat(
                F.lit("refunds="), F.col("refunds"), F.lit(", purchases="), F.col("purchases")
            ).alias("notes"),
        )
    )
