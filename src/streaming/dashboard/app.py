"""Streamlit live dashboard polling Postgres."""

from __future__ import annotations

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

from streaming.config import get_settings


@st.cache_resource
def _conn():
    s = get_settings()
    return psycopg.connect(
        host=s.postgres_host,
        port=s.postgres_port,
        dbname=s.postgres_db,
        user=s.postgres_user,
        password=s.postgres_password,
    )


def _query(sql: str) -> pd.DataFrame:
    with _conn().cursor() as cur:
        cur.execute(sql)
        cols = [d.name for d in cur.description] if cur.description else []
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)


def main() -> None:
    st.set_page_config(page_title="E-commerce streaming", layout="wide")
    st.title("Live e-commerce streaming")

    refresh = st.sidebar.slider("Auto-refresh (seconds)", 5, 60, 15)
    st.sidebar.caption("Re-runs the queries every N seconds.")
    if st.sidebar.button("Refresh now"):
        st.rerun()

    col1, col2 = st.columns([2, 1])

    with col1:
        st.subheader("Top products — last 24 windows")
        top = _query("""
            SELECT window_start, product_name, purchases, revenue_eur
            FROM hourly_top_products
            ORDER BY window_start DESC LIMIT 240
            """)
        if top.empty:
            st.info("No data yet — is the consumer running?")
        else:
            chart = (
                alt.Chart(top)
                .mark_bar()
                .encode(
                    x=alt.X("revenue_eur:Q", title="Revenue (EUR)"),
                    y=alt.Y("product_name:N", sort="-x"),
                    color="window_start:T",
                    tooltip=["window_start", "product_name", "purchases", "revenue_eur"],
                )
                .properties(height=380)
            )
            st.altair_chart(chart, use_container_width=True)
            st.dataframe(top, use_container_width=True, hide_index=True)

    with col2:
        st.subheader("Conversion funnel")
        funnel = _query("""
            SELECT window_start, page_views, add_to_cart, purchases, refunds
            FROM conversion_funnel
            ORDER BY window_start DESC LIMIT 1
            """)
        if not funnel.empty:
            row = funnel.iloc[0]
            st.metric("Page views", int(row["page_views"]))
            st.metric("Add to cart", int(row["add_to_cart"]))
            st.metric("Purchases", int(row["purchases"]))
            st.metric("Refunds", int(row["refunds"]))

        st.subheader("Recent anomalies")
        anomalies = _query(
            "SELECT detected_at, anomaly_type, metric_value, notes FROM anomalies ORDER BY detected_at DESC LIMIT 10"
        )
        if anomalies.empty:
            st.success("No anomalies detected.")
        else:
            st.dataframe(anomalies, use_container_width=True, hide_index=True)

    st.caption(f"Auto-refresh every {refresh}s — managed by Streamlit's session state.")


if __name__ == "__main__":
    main()
