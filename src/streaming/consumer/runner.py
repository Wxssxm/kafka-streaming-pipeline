"""Consumer runner: read Kafka, apply transforms, write to Postgres via foreachBatch."""

from __future__ import annotations

from loguru import logger
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.config import get_settings
from streaming.consumer.transforms import (
    EVENT_SCHEMA,
    aggregate_conversion_funnel,
    aggregate_top_products,
    detect_refund_anomalies,
)


def _build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ecommerce-streaming")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4",
        )
        .config("spark.sql.streaming.checkpointLocation", get_settings().spark_checkpoint_dir)
        .getOrCreate()
    )


def _read_kafka_stream(spark: SparkSession) -> DataFrame:
    s = get_settings()
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.kafka_bootstrap_servers)
        .option("subscribe", s.kafka_topic)
        .option("startingOffsets", "latest")
        .load()
    )
    return raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select(
        "e.*"
    )


def _write_to_postgres(df: DataFrame, table: str) -> None:
    s = get_settings()
    df.write.format("jdbc").mode("append").option("url", s.jdbc_url).option(
        "dbtable", table
    ).option("user", s.postgres_user).option("password", s.postgres_password).option(
        "driver", "org.postgresql.Driver"
    ).save()


def run_consumer() -> None:
    """Spin up Spark, attach to Kafka, write aggregates to Postgres on every micro-batch."""
    s = get_settings()
    spark = _build_spark()
    spark.sparkContext.setLogLevel("WARN")
    events = _read_kafka_stream(spark)

    def _on_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        top = aggregate_top_products(batch_df, s.window_duration)
        funnel = aggregate_conversion_funnel(batch_df, s.window_duration)
        anomalies = detect_refund_anomalies(funnel)

        _write_to_postgres(top, "hourly_top_products")
        _write_to_postgres(funnel, "conversion_funnel")
        if not anomalies.isEmpty():
            _write_to_postgres(anomalies, "anomalies")
        logger.info("batch {} written: rows={}", batch_id, batch_df.count())

    query = events.writeStream.foreachBatch(_on_batch).outputMode("append").start()
    query.awaitTermination()
