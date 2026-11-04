"""Composition root: builds the object graph from Settings and runs the long-lived processes."""
from __future__ import annotations

import random
import threading
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, Producer

from .api.app import ApiContext
from .api.server import ApiServer
from .config import PROJECT_ROOT, Settings
from .logging import get_logger
from .messaging.consumer import StatusConsumer
from .messaging.kafka_config import consumer_config, producer_config
from .messaging.outbox_relay import OutboxRelay
from .messaging.producer import KafkaPublisher
from .persistence.init_db import init_db
from .persistence.mongo import MongoUnitOfWork, NullUnitOfWork, UnitOfWork, make_client
from .persistence.repositories import (
    BatchRepository,
    CatalogRepository,
    CounterRepository,
    OrphanRepository,
    OutboxRepository,
    PaymentRepository,
    ProcessedEventRepository,
)
from .scenarios.catalog import Catalog
from .scenarios.selector import ScenarioSelector
from .scheduler import install_signal_handlers, run_controlled
from .services.control import GenerationControl
from .services.custom_service import CustomPaymentService
from .services.generation_service import GenerationService
from .services.status_service import StatusService
from .stub.orchestrator_stub import STUB_GROUP, OrchestratorStub

log = get_logger(__name__)
SEED_DIR = PROJECT_ROOT / "db" / "seed"
DRAIN_SECONDS = 10


@dataclass
class Repos:
    catalog: CatalogRepository
    counters: CounterRepository
    payments: PaymentRepository
    outbox: OutboxRepository
    batches: BatchRepository
    processed: ProcessedEventRepository
    orphans: OrphanRepository

    @classmethod
    def for_db(cls, db) -> Repos:
        return cls(CatalogRepository(db), CounterRepository(db), PaymentRepository(db), OutboxRepository(db),
                   BatchRepository(db), ProcessedEventRepository(db), OrphanRepository(db))


def open_db(settings: Settings):
    client = make_client(settings)
    return client, client[settings.mongo.database]


def bootstrap(db) -> Catalog:
    """init-db + seed (both idempotent), then load the catalog."""
    init_db(db)
    repo = CatalogRepository(db)
    repo.seed(SEED_DIR)
    return repo.load()


def make_uow(settings: Settings, client) -> UnitOfWork:
    if settings.mongo.use_transactions:
        return MongoUnitOfWork(client)
    log.warning("mongo_transactions_disabled", note="standalone mongod: payment+outbox writes are NOT atomic")
    return NullUnitOfWork()


def build_publisher(settings: Settings, repos: Repos) -> KafkaPublisher:
    return KafkaPublisher(Producer(producer_config(settings)), repos.outbox, repos.payments,
                          settings.producer.flush_timeout_seconds)


def build_generation_service(settings: Settings, client, db, catalog: Catalog, repos: Repos,
                             publisher: KafkaPublisher | None) -> GenerationService:
    rng = random.Random(settings.generation.random_seed)
    return GenerationService(settings, catalog, ScenarioSelector(catalog, settings.generation, rng), repos.counters,
                             repos.payments, repos.outbox, repos.batches, make_uow(settings, client), publisher, rng)


def build_status_consumer(settings: Settings, client, repos: Repos) -> StatusConsumer:
    service = StatusService(settings.consumer.group_id, repos.payments, repos.processed, repos.orphans,
                            make_uow(settings, client))
    return StatusConsumer(Consumer(consumer_config(settings)), service, Producer(producer_config(settings)), settings)


def build_stub(settings: Settings, repos: Repos) -> OrchestratorStub:
    return OrchestratorStub(settings, Consumer(consumer_config(settings, group_id=STUB_GROUP, static_member=False)),
                            Producer(producer_config(settings)), repos.payments)


def _guard(name: str, fn, stop: threading.Event, failures: list[str]) -> None:
    try:
        fn()
    except Exception:  # noqa: BLE001
        log.exception("worker_crashed", worker=name)
        failures.append(name)
        stop.set()  # fail fast so the container restarts and uncommitted offsets are re-read


def run_service(settings: Settings, mode: str | None = None, do_bootstrap: bool = True) -> int:
    """Run producer and/or consumer per app.run_mode. Returns a process exit code (1 if a worker crashed)."""
    mode = mode or settings.app.run_mode
    stop = threading.Event()
    install_signal_handlers(stop)
    client, db = open_db(settings)
    catalog = bootstrap(db) if do_bootstrap else CatalogRepository(db).load()
    repos = Repos.for_db(db)
    failures: list[str] = []
    threads: list[threading.Thread] = []

    def start(name: str, fn) -> None:
        t = threading.Thread(target=_guard, args=(name, fn, stop, failures), name=name, daemon=True)
        t.start()
        threads.append(t)

    publisher: KafkaPublisher | None = None
    producing = mode in ("all", "producer") and settings.producer.enabled
    consuming = mode in ("all", "consumer") and settings.consumer.enabled
    if producing:
        publisher = build_publisher(settings, repos)
        relay = OutboxRelay(repos.outbox, publisher, settings.outbox)
        start("outbox-relay", lambda: relay.run(stop))
    if consuming:
        consumer = build_status_consumer(settings, client, repos)
        start("status-consumer", lambda: consumer.run(stop))
    if settings.stub_orchestrator.enabled:
        stub = build_stub(settings, repos)
        start("stub-orchestrator", lambda: stub.run(stop))

    control = GenerationControl(settings.generation)
    gen: GenerationService | None = None
    custom: CustomPaymentService | None = None
    if producing:
        gen = build_generation_service(settings, client, db, catalog, repos, publisher)
        custom = CustomPaymentService(settings, catalog, repos.counters, repos.payments, repos.outbox, repos.batches,
                                      make_uow(settings, client), publisher)
    api: ApiServer | None = None
    if settings.api.enabled:
        api = ApiServer(ApiContext(settings, control, db["payments"], custom, gen))
        api.start()
    if not settings.generation.enabled:
        log.info("automatic_generation_off", hint="enable it in Swagger: POST /api/v1/mock/generation/enable")

    if gen is not None:
        generator = gen

        def tick(n: int, p) -> None:
            with control.run_lock:
                res = generator.run_tick(n, formats=list(p.formats), per_format_count=p.per_format_count)
            control.record(res.batch_id, res.generated)

        log.info("scheduler_started", interval=settings.generation.interval_seconds,
                 per_format=settings.generation.per_format_count, max_ticks=settings.generation.max_ticks,
                 enabled=settings.generation.enabled)
        run_controlled(tick, control, stop, settings.generation.max_ticks)
        if settings.generation.max_ticks is not None and consuming and not stop.is_set():
            log.info("draining_status_replies", seconds=DRAIN_SECONDS)  # bounded demo: let replies arrive
            stop.wait(DRAIN_SECONDS)
    elif threads or api is not None:
        stop.wait()  # nothing to schedule: serve consumer/relay/API until signalled or a worker crashes

    stop.set()
    if api is not None:
        api.stop()
    for t in threads:
        t.join(timeout=15)
    if publisher:
        publisher.flush()
    client.close()
    return 1 if failures else 0


def run_stub_only(settings: Settings) -> int:
    stop = threading.Event()
    install_signal_handlers(stop)
    client, db = open_db(settings)
    build_stub(settings, Repos.for_db(db)).run(stop)
    client.close()
    return 0


def run_consumer_only(settings: Settings) -> int:
    stop = threading.Event()
    install_signal_handlers(stop)
    client, db = open_db(settings)
    build_status_consumer(settings, client, Repos.for_db(db)).run(stop)
    client.close()
    return 0


def run_relay_only(settings: Settings, once: bool = False) -> int:
    stop = threading.Event()
    install_signal_handlers(stop)
    client, db = open_db(settings)
    repos = Repos.for_db(db)
    publisher = build_publisher(settings, repos)
    relay = OutboxRelay(repos.outbox, publisher, settings.outbox)
    if once:
        relay.relay_once()
    else:
        relay.run(stop)
    publisher.flush()
    client.close()
    return 0


def on_demand(settings: Settings, *, formats: list[str] | None, count: int | None, category: str | None,
              idempotency_key: str | None, requested_by: str) -> dict[str, Any]:
    from ulid import ULID

    from .persistence.repositories import GenerationRequestRepository, utcnow

    client, db = open_db(settings)
    catalog = bootstrap(db)
    repos = Repos.for_db(db)
    req_id = "req_" + str(ULID())
    req: dict[str, Any] = {
        "_id": req_id, "requested_by": requested_by, "requested_at": utcnow(), "status": "RUNNING",
        "spec": {"formats": formats or settings.generation.formats,
                 "per_format_count": count if count is not None else settings.generation.per_format_count,
                 "categories": [category] if category else None,
                 "include_invalid": settings.generation.include_invalid},
    }
    if idempotency_key:  # omit when None: the unique index is sparse, an explicit null would collide
        req["idempotency_key"] = idempotency_key
    if not GenerationRequestRepository(db).create(req):
        client.close()
        return {"skipped": True, "reason": f"idempotency_key {idempotency_key!r} already used"}
    publisher = build_publisher(settings, repos)
    gen = build_generation_service(settings, client, db, catalog, repos, publisher)
    res = gen.run_tick(0, trigger="ON_DEMAND", request_id=req_id, formats=formats, per_format_count=count,
                       category=category)
    db["generation_requests"].update_one({"_id": req_id}, {"$set": {"status": "DONE", "batch_id": res.batch_id}})
    client.close()
    return {"request_id": req_id, "batch_id": res.batch_id, "generated": res.generated, "published": res.published,
            "failed_validation": res.failed_validation, "errors": res.errors}
