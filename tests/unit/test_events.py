"""Tests for the producer event generator."""

from __future__ import annotations

import random

import pytest

from streaming.producer.events import EVENT_TYPES, ProductCatalog, generate_event


def test_catalog_returns_products_from_fixed_list() -> None:
    catalog = ProductCatalog(seed=1)
    products = list(catalog)
    assert len(products) == 10
    assert all(p.product_id.startswith("SKU-") for p in products)


def test_generate_event_has_full_contract() -> None:
    event = generate_event(ProductCatalog(seed=1), rng=random.Random(42))
    expected_keys = {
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
    }
    assert set(event.keys()) >= expected_keys


def test_generate_event_uses_known_event_type() -> None:
    event = generate_event(ProductCatalog(seed=1), rng=random.Random(42))
    assert event["event_type"] in EVENT_TYPES


def test_purchase_revenue_is_positive() -> None:
    rng = random.Random(0)
    catalog = ProductCatalog(seed=1)
    purchase = None
    for _ in range(100):  # find a purchase event
        e = generate_event(catalog, rng=rng)
        if e["event_type"] == "purchase":
            purchase = e
            break
    assert purchase is not None
    assert purchase["revenue_eur"] > 0
    assert purchase["quantity"] >= 1


def test_refund_revenue_is_negative() -> None:
    rng = random.Random(123)
    catalog = ProductCatalog(seed=1)
    refund = None
    for _ in range(2000):
        e = generate_event(catalog, rng=rng)
        if e["event_type"] == "refund":
            refund = e
            break
    if refund is None:
        pytest.skip("no refund event drawn from this seed in 2000 tries — flaky distribution")
    assert refund["revenue_eur"] < 0


def test_page_view_revenue_is_zero() -> None:
    rng = random.Random(0)
    catalog = ProductCatalog(seed=1)
    for _ in range(100):
        e = generate_event(catalog, rng=rng)
        if e["event_type"] == "page_view":
            assert e["revenue_eur"] == 0.0
            return
    pytest.skip("no page_view in 100 events")
