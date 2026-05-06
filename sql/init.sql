-- Initial schema applied to the streaming database on first boot.
-- Spark Structured Streaming writes via foreachBatch into these tables.

CREATE TABLE IF NOT EXISTS hourly_top_products (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    product_id      TEXT NOT NULL,
    product_name    TEXT NOT NULL,
    purchases       BIGINT NOT NULL,
    revenue_eur     NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (window_start, product_id)
);

CREATE INDEX IF NOT EXISTS top_products_window_idx
    ON hourly_top_products (window_start DESC);


CREATE TABLE IF NOT EXISTS conversion_funnel (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    page_views      BIGINT NOT NULL,
    add_to_cart     BIGINT NOT NULL,
    purchases       BIGINT NOT NULL,
    refunds         BIGINT NOT NULL,
    PRIMARY KEY (window_start)
);


CREATE TABLE IF NOT EXISTS anomalies (
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    window_start    TIMESTAMPTZ NOT NULL,
    anomaly_type    TEXT NOT NULL,
    metric_value    NUMERIC(14, 2) NOT NULL,
    threshold       NUMERIC(14, 2) NOT NULL,
    notes           TEXT
);

CREATE INDEX IF NOT EXISTS anomalies_detected_idx ON anomalies (detected_at DESC);
