"""Producer: synthesize e-commerce events and publish them to Kafka."""

from streaming.producer.events import EVENT_TYPES, ProductCatalog, generate_event
from streaming.producer.runner import run_producer

__all__ = ["EVENT_TYPES", "ProductCatalog", "generate_event", "run_producer"]
