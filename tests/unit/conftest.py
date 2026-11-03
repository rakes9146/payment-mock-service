from __future__ import annotations

import random
from dataclasses import dataclass

import mongomock
import pytest

from payment_mock.config import Settings, load_settings
from payment_mock.messaging.producer import KafkaPublisher
from payment_mock.persistence.mongo import NullUnitOfWork
from payment_mock.persistence.repositories import CatalogRepository
from payment_mock.runtime import SEED_DIR, Repos
from payment_mock.scenarios.selector import ScenarioSelector
from payment_mock.services.generation_service import GenerationService
from payment_mock.services.status_service import StatusService
from tests.fakes import FakeProducer


@dataclass
class Env:
    settings: Settings
    db: mongomock.Database
    repos: Repos
    producer: FakeProducer
    publisher: KafkaPublisher
    gen: GenerationService
    status: StatusService

    def new_generation_service(self, settings: Settings | None = None, publisher=None) -> GenerationService:
        s = settings or self.settings
        rng = random.Random(s.generation.random_seed)
        catalog = CatalogRepository(self.db).load()
        return GenerationService(s, catalog, ScenarioSelector(catalog, s.generation, rng), self.repos.counters,
                                 self.repos.payments, self.repos.outbox, self.repos.batches, NullUnitOfWork(),
                                 publisher if publisher is not None else self.publisher, rng)


@pytest.fixture
def env() -> Env:
    settings = load_settings(generation={"random_seed": 1})
    db = mongomock.MongoClient(tz_aware=True)["mockdb"]
    repos = Repos.for_db(db)
    repos.catalog.seed(SEED_DIR)
    # mirror the unique indexes mongo-init.js creates
    db.payments.create_index([("source_system", 1), ("txn_ref", 1)], unique=True)
    db.processed_events.create_index([("consumer", 1), ("event_id", 1)], unique=True)
    producer = FakeProducer()
    publisher = KafkaPublisher(producer, repos.outbox, repos.payments)
    e = Env(settings, db, repos, producer, publisher, None, None)  # type: ignore[arg-type]
    e.gen = e.new_generation_service()
    e.status = StatusService("payment-mock-status", repos.payments, repos.processed, repos.orphans, NullUnitOfWork())
    return e
