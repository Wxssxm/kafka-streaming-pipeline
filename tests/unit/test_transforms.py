"""Tests for the Spark transforms (run on batch DataFrames in local mode)."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import SparkSession

from streaming.consumer.transforms import (
    aggregate_conversion_funnel,
    aggregate_top_products,
    detect_refund_anomalies,
)


def _build_events(spark: SparkSession):
    rows = [
        (
            "evt-1",
            "page_view",
            datetime(2026, 5, 6, 12, 0, tzinfo=UTC),
            "u1",
            "s1",
            "SKU-0001",
            "Speaker",
            49.90,
            1,
            0.0,
            "FR",
        ),
        (
            "evt-2",
            "add_to_cart",
            datetime(2026, 5, 6, 12, 1, tzinfo=UTC),
            "u1",
            "s1",
            "SKU-0001",
            "Speaker",
            49.90,
            1,
            0.0,
            "FR",
        ),
        (
            "evt-3",
            "purchase",
            datetime(2026, 5, 6, 12, 2, tzinfo=UTC),
            "u1",
            "s1",
            "SKU-0001",
            "Speaker",
            49.90,
            2,
            99.80,
            "FR",
        ),
        (
            "evt-4",
            "purchase",
            datetime(2026, 5, 6, 12, 3, tzinfo=UTC),
            "u2",
            "s2",
            "SKU-0002",
            "USB Hub",
            29.50,
            1,
            29.50,
            "DE",
        ),
        (
            "evt-5",
            "refund",
            datetime(2026, 5, 6, 12, 4, tzinfo=UTC),
            "u3",
            "s3",
            "SKU-0001",
            "Speaker",
            49.90,
            1,
            -49.90,
            "FR",
        ),
    ]
    columns = [
        "event_id",
        "event_type",
        "ts",
        "user_id",
        "session_id",
        "product_id",
        "product_name",
        "unit_price_eur",
        "quantity",
        "revenue_eur",
        "country",
    ]
    return spark.createDataFrame(rows, columns)


def test_top_products_groups_purchases_by_product(spark: SparkSession) -> None:
    df = _build_events(spark)
    out = aggregate_top_products(df, "1 hour").orderBy("product_id").collect()

    assert len(out) == 2
    by_id = {row["product_id"]: row for row in out}
    assert by_id["SKU-0001"]["purchases"] == 1
    assert by_id["SKU-0001"]["revenue_eur"] == 99.80
    assert by_id["SKU-0002"]["purchases"] == 1


def test_conversion_funnel_counts_each_event_type(spark: SparkSession) -> None:
    df = _build_events(spark)
    out = aggregate_conversion_funnel(df, "1 hour").collect()
    assert len(out) == 1
    row = out[0]
    assert row["page_views"] == 1
    assert row["add_to_cart"] == 1
    assert row["purchases"] == 2
    assert row["refunds"] == 1


def test_refund_anomalies_fires_above_threshold(spark: SparkSession) -> None:
    df = _build_events(spark)
    funnel = aggregate_conversion_funnel(df, "1 hour")
    out = detect_refund_anomalies(funnel, refund_ratio_threshold=0.05).collect()
    # 1 refund / 2 purchases = 0.5 — well above 0.05
    assert len(out) == 1
    assert out[0]["anomaly_type"] == "refund_spike"
    assert out[0]["metric_value"] == 0.5


def test_refund_anomalies_silent_below_threshold(spark: SparkSession) -> None:
    df = _build_events(spark)
    funnel = aggregate_conversion_funnel(df, "1 hour")
    out = detect_refund_anomalies(funnel, refund_ratio_threshold=0.99).collect()
    assert out == []
