"""Typer CLI."""

from __future__ import annotations

import typer
from rich.console import Console

from streaming.config import get_settings
from streaming.producer.runner import run_producer

app = typer.Typer(
    name="streaming",
    help="Real-time e-commerce streaming pipeline (Kafka -> Spark -> Postgres -> Streamlit).",
    no_args_is_help=True,
    add_completion=False,
)
console = Console()


@app.command()
def producer() -> None:
    """Start the Faker-driven event producer."""
    s = get_settings()
    console.print(
        f"[cyan]producer -> {s.kafka_bootstrap_servers} topic={s.kafka_topic} rate={s.producer_rate}/s[/]"
    )
    run_producer(
        bootstrap_servers=s.kafka_bootstrap_servers,
        topic=s.kafka_topic,
        rate_per_second=s.producer_rate,
    )


@app.command()
def consumer() -> None:
    """Start the Spark Structured Streaming consumer."""
    # Imported lazily so unit tests don't need Spark to import the CLI.
    from streaming.consumer.runner import run_consumer

    run_consumer()


if __name__ == "__main__":
    app()
