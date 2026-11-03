"""Settings -> librdkafka config dicts (references/kafka-contracts.md sections 5, 6, 9)."""
from __future__ import annotations

from typing import Any

from ..config import Settings


def _security(s: Settings) -> dict[str, Any]:
    k = s.kafka
    cfg: dict[str, Any] = {"security.protocol": k.security_protocol}
    if k.address_family:
        cfg["broker.address.family"] = k.address_family
    if k.security_protocol.startswith("SASL"):
        cfg.update({"sasl.mechanism": k.sasl_mechanism, "sasl.username": k.sasl_username,
                    "sasl.password": k.sasl_password})
    if k.ssl_ca_location:
        cfg["ssl.ca.location"] = k.ssl_ca_location
    return cfg


def producer_config(s: Settings) -> dict[str, Any]:
    p = s.producer
    return {
        "bootstrap.servers": s.kafka.bootstrap_servers,
        "client.id": f"{s.kafka.client_id}-{s.app.instance_id}",
        "acks": p.acks,
        "enable.idempotence": p.enable_idempotence,
        "linger.ms": p.linger_ms,
        "compression.type": p.compression_type,
        "delivery.timeout.ms": p.delivery_timeout_ms,
        **_security(s),
    }


def consumer_config(s: Settings, *, group_id: str | None = None, static_member: bool = True) -> dict[str, Any]:
    c = s.consumer
    cfg: dict[str, Any] = {
        "bootstrap.servers": s.kafka.bootstrap_servers,
        "client.id": f"{s.kafka.client_id}-{s.app.instance_id}-consumer",
        "group.id": group_id or c.group_id,
        "auto.offset.reset": c.auto_offset_reset,
        "enable.auto.commit": False,  # commit only after the Mongo write succeeds
        "session.timeout.ms": c.session_timeout_ms,
        "max.poll.interval.ms": c.max_poll_interval_ms,
        "partition.assignment.strategy": "cooperative-sticky",
        **_security(s),
    }
    if static_member:
        cfg["group.instance.id"] = s.app.instance_id
    return cfg
