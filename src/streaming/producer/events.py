"""Event generation logic — pure functions, no Kafka dependency.

Splitting this from the runner makes it trivially unit-testable and lets the
consumer's tests reuse the same fixtures.
"""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from faker import Faker

EVENT_TYPES: tuple[str, ...] = ("page_view", "add_to_cart", "purchase", "refund")
EVENT_WEIGHTS: tuple[float, ...] = (0.70, 0.18, 0.10, 0.02)


@dataclass(frozen=True, slots=True)
class Product:
    product_id: str
    name: str
    price_eur: float


class ProductCatalog:
    """Small fixed catalog so consumer aggregations have stable keys."""

    def __init__(self, seed: int | None = 42) -> None:
        rng = random.Random(seed)
        rows = [
            ("SKU-0001", "Bluetooth Speaker", 49.90),
            ("SKU-0002", "USB-C Hub", 29.50),
            ("SKU-0003", "Mechanical Keyboard", 119.00),
            ("SKU-0004", "Noise-Cancelling Headphones", 249.00),
            ("SKU-0005", "Standing Desk Mat", 35.00),
            ("SKU-0006", "Webcam 1080p", 65.00),
            ("SKU-0007", "Coffee Grinder", 89.00),
            ("SKU-0008", "Yoga Mat", 22.00),
            ("SKU-0009", "Wool Blanket", 75.00),
            ("SKU-0010", "Cast Iron Skillet", 55.00),
        ]
        rng.shuffle(rows)
        self._products = [Product(*r) for r in rows]

    def random(self, rng: random.Random) -> Product:
        return rng.choice(self._products)

    def __iter__(self):
        return iter(self._products)


def generate_event(
    catalog: ProductCatalog,
    *,
    rng: random.Random | None = None,
    faker: Faker | None = None,
    now: datetime | None = None,
) -> dict:
    """Build one event dict matching the Kafka payload contract."""
    rng = rng or random.Random()
    faker = faker or Faker()
    timestamp = now or datetime.now(tz=UTC)
    event_type = rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    product = catalog.random(rng)

    quantity = 1 if event_type != "purchase" else rng.randint(1, 4)
    revenue = (
        round(product.price_eur * quantity, 2) if event_type in ("purchase", "refund") else 0.0
    )
    if event_type == "refund":
        revenue = -revenue

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "ts": timestamp.isoformat(),
        "user_id": faker.uuid4(),
        "session_id": str(uuid.uuid4()),
        "product_id": product.product_id,
        "product_name": product.name,
        "unit_price_eur": product.price_eur,
        "quantity": quantity,
        "revenue_eur": revenue,
        "country": faker.country_code(representation="alpha-2"),
    }
