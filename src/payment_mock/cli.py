"""payment-mock CLI (typer)."""
from __future__ import annotations

import getpass
import json
from typing import Annotated

import typer

from .config import PROJECT_ROOT, Settings, load_settings
from .logging import setup_logging

app = typer.Typer(help="Payment Mock Service for the sanctions screening POC", no_args_is_help=True)


def _settings() -> Settings:
    s = load_settings()
    setup_logging(s.app.log_level)
    return s


@app.command()
def run(
    mode: Annotated[str | None, typer.Option(help="all | producer | consumer (default: app.run_mode)")] = None,
    bootstrap: Annotated[bool, typer.Option(help="run init-db + seed first (idempotent)")] = True,
) -> None:
    """Generate payments on a schedule, publish them, and consume status replies."""
    from .runtime import run_service

    raise typer.Exit(run_service(_settings(), mode, bootstrap))


@app.command()
def generate(
    formats: Annotated[list[str] | None, typer.Option("--format", help="repeatable; default all")] = None,
    count: Annotated[int | None, typer.Option(help="payments per format")] = None,
    category: Annotated[str | None, typer.Option(help="force one category")] = None,
    idempotency_key: Annotated[str | None, typer.Option(help="repeat calls with the same key do nothing")] = None,
) -> None:
    """One on-demand batch (does not start the scheduler)."""
    from .runtime import on_demand

    out = on_demand(_settings(), formats=formats, count=count, category=category, idempotency_key=idempotency_key,
                    requested_by=getpass.getuser())
    typer.echo(json.dumps(out, indent=2, default=str))
    raise typer.Exit(1 if out.get("errors") else 0)


@app.command()
def consume() -> None:
    """Run only the status consumer."""
    from .runtime import run_consumer_only

    raise typer.Exit(run_consumer_only(_settings()))


@app.command()
def relay(once: Annotated[bool, typer.Option(help="relay stale rows once and exit")] = False) -> None:
    """Run only the outbox relay."""
    from .runtime import run_relay_only

    raise typer.Exit(run_relay_only(_settings(), once))


@app.command("init-db")
def init_db_cmd() -> None:
    """Create collections, validators and indexes (idempotent)."""
    from .persistence.init_db import init_db
    from .runtime import open_db

    s = _settings()
    client, db = open_db(s)
    for line in init_db(db):
        typer.echo(line)
    client.close()


@app.command()
def seed() -> None:
    """Upsert db/seed/*.json into mockdb (same result as mongoimport --mode upsert)."""
    from .persistence.repositories import CatalogRepository
    from .runtime import SEED_DIR, open_db

    s = _settings()
    client, db = open_db(s)
    for coll, n in CatalogRepository(db).seed(SEED_DIR).items():
        typer.echo(f"{coll}: {n} documents upserted")
    client.close()


@app.command()
def report(
    batch_id: Annotated[str | None, typer.Option(help="limit to one batch")] = None,
    strict: Annotated[bool, typer.Option(help="exit 1 unless every payment matched")] = False,
) -> None:
    """Expected-vs-actual summary per category and format."""
    from .reporting.report import build_report, render_text
    from .runtime import open_db

    s = _settings()
    client, db = open_db(s)
    rep = build_report(db, batch_id)
    typer.echo(render_text(rep))
    client.close()
    if strict and not rep.ok:
        raise typer.Exit(1)


@app.command("stub-orchestrator")
def stub_orchestrator() -> None:
    """TEST ONLY: fake orchestrator that replays expected outcomes as status events."""
    from .runtime import run_stub_only

    raise typer.Exit(run_stub_only(_settings()))


@app.command("create-topics")
def create_topics() -> None:
    """Create any missing topics on the configured broker (3/3/1 partitions, 7d/30d/30d retention)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    from .messaging.kafka_config import producer_config

    s = _settings()
    admin = AdminClient({k: v for k, v in producer_config(s).items() if k.startswith(("bootstrap", "security", "sasl", "ssl", "broker."))})
    existing = set(admin.list_topics(timeout=10).topics)
    day = 24 * 3600 * 1000
    wanted = [(s.producer.topic, 3, 7 * day), (s.consumer.topic, 3, 30 * day), (s.consumer.dlq_topic, 1, 30 * day)]
    new = [NewTopic(t, p, 1, config={"retention.ms": str(r)}) for t, p, r in wanted if t not in existing]
    for t, f in (admin.create_topics(new).items() if new else []):
        f.result()
        typer.echo(f"created {t}")
    typer.echo("topics present: " + ", ".join(t for t, _, _ in wanted))


@app.command()
def home() -> None:
    """Print the project root the service resolved (config/contracts/db live here)."""
    typer.echo(str(PROJECT_ROOT))


if __name__ == "__main__":
    app()
