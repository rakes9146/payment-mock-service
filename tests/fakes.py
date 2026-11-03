"""In-memory stand-ins for confluent_kafka objects."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any


class FakeDelivered:
    def __init__(self, partition: int, offset: int):
        self._p, self._o = partition, offset

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o


@dataclass
class Produced:
    topic: str
    key: bytes | None
    value: bytes
    headers: Any
    on_delivery: Any


class FakeProducer:
    """Delivers callbacks on poll()/flush() like librdkafka. Set fail=True to simulate delivery errors."""

    def __init__(self, fail: bool = False, raise_on_produce: Exception | None = None):
        self.fail = fail
        self.raise_on_produce = raise_on_produce
        self.sent: list[Produced] = []
        self._queue: list[Produced] = []
        self._offset = 0

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        if self.raise_on_produce:
            raise self.raise_on_produce
        p = Produced(topic, key, value, headers, on_delivery)
        self.sent.append(p)
        self._queue.append(p)

    def _deliver(self) -> int:
        n = 0
        while self._queue:
            p = self._queue.pop(0)
            n += 1
            if p.on_delivery:
                if self.fail:
                    p.on_delivery(RuntimeError("broker down"), None)
                else:
                    p.on_delivery(None, FakeDelivered(self._offset % 3, self._offset))
                    self._offset += 1
        return n

    def poll(self, timeout: float = 0) -> int:
        return self._deliver()

    def flush(self, timeout: float = 0) -> int:
        self._deliver()
        return 0

    def events(self, topic: str | None = None) -> list[dict]:
        return [json.loads(p.value) for p in self.sent if topic is None or p.topic == topic]


class FakeMsg:
    def __init__(self, value: bytes | None, key: bytes | None = None, topic: str = "t", partition: int = 0,
                 offset: int = 0, error: Any = None):
        self._v, self._k, self._t, self._p, self._o, self._e = value, key, topic, partition, offset, error

    def value(self):
        return self._v

    def key(self):
        return self._k

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def error(self):
        return self._e


@dataclass
class FakeConsumer:
    commits: list[Any] = field(default_factory=list)
    subscribed: list[str] = field(default_factory=list)

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout=0):
        return None

    def commit(self, message=None, asynchronous=False):
        self.commits.append(message)

    def close(self):
        pass
