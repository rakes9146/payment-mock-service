"""Typed settings: YAML defaults + local overrides + MOCK__ env vars (env wins)."""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    YamlConfigSettingsSource,
)

PROJECT_ROOT = Path(os.environ.get("MOCK_HOME") or Path(__file__).resolve().parents[2])


class AppCfg(BaseModel):
    name: str = "payment-mock"
    instance_id: str = "mock-1"
    run_mode: Literal["all", "producer", "consumer"] = "all"
    log_level: str = "INFO"


class GenerationCfg(BaseModel):
    enabled: bool = False        # automatic sending is OFF at start; switch it on in Swagger (POST /api/v1/mock/generation/enable)
    interval_seconds: float = 10
    per_format_count: int = 5
    formats: list[str] = Field(default_factory=lambda: ["NEFT", "RTGS", "MT103", "PACS008"])
    category_mode: Literal["round_robin", "weighted"] = "round_robin"
    round_robin_plan: list[str] = Field(
        default_factory=lambda: ["CLEAN", "CLEAN", "LEVEL_1_BASE", "LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW"]
    )
    weights: dict[str, float] = Field(
        default_factory=lambda: {
            "CLEAN": 0.4,
            "LEVEL_1_BASE": 0.2,
            "LEVEL_2_ADVANCED": 0.2,
            "LEVEL_3_HUMAN_REVIEW": 0.2,
            "INVALID": 0.0,
        }
    )
    include_invalid: bool = False
    duplicate_rate: float = Field(0.0, ge=0, le=1)
    random_seed: int | None = None
    max_ticks: int | None = None


class KafkaCfg(BaseModel):
    bootstrap_servers: str = "localhost:9092"
    client_id: str = "payment-mock"
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = "SCRAM-SHA-512"
    sasl_username: str | None = None
    sasl_password: str | None = None  # env only
    ssl_ca_location: str | None = None
    address_family: str | None = None  # 'v4' to ignore IPv6 listeners on localhost


class ProducerCfg(BaseModel):
    enabled: bool = True
    topic: str = "payments.inbound.v1"
    acks: str = "all"
    enable_idempotence: bool = True
    linger_ms: int = 0
    compression_type: str = "none"
    delivery_timeout_ms: int = 30000
    flush_timeout_seconds: float = 10


class ConsumerCfg(BaseModel):
    enabled: bool = True
    topic: str = "payment.status.v1"
    group_id: str = "payment-mock-status"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    session_timeout_ms: int = 45000
    max_poll_interval_ms: int = 300000
    poll_timeout_seconds: float = 1.0
    dlq_topic: str = "payment.status.dlq.v1"


class OutboxCfg(BaseModel):
    relay_interval_seconds: float = 2
    stale_after_seconds: float = 2
    batch_size: int = 100


class MongoCfg(BaseModel):
    uri: str = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
    database: str = "mockdb"
    server_selection_timeout_ms: int = 5000
    # False only for a standalone mongod (no replica set). Loses the atomic payment+outbox write, so a crash
    # between the two inserts can drop a publish. Keep True (replica set) for anything but local dev.
    use_transactions: bool = True


class ApiCfg(BaseModel):
    enabled: bool = True
    host: str = "0.0.0.0"
    port: int = 8090
    api_key: str | None = None  # when set, every call needs the header X-API-Key (env only: MOCK__API__API_KEY)


class StubCfg(BaseModel):
    enabled: bool = False
    delay_ms: int = 200


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MOCK__", env_nested_delimiter="__", extra="ignore")

    app: AppCfg = AppCfg()
    generation: GenerationCfg = GenerationCfg()  # type: ignore[call-arg]
    kafka: KafkaCfg = KafkaCfg()
    producer: ProducerCfg = ProducerCfg()
    consumer: ConsumerCfg = ConsumerCfg()
    outbox: OutboxCfg = OutboxCfg()
    mongo: MongoCfg = MongoCfg()
    stub_orchestrator: StubCfg = StubCfg()
    api: ApiCfg = ApiCfg()

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        files = [PROJECT_ROOT / "config" / "config.yaml", PROJECT_ROOT / "config" / "config.local.yaml"]
        extra = os.environ.get("MOCK_CONFIG")
        if extra:
            files.append(Path(extra))
        yaml_src = YamlConfigSettingsSource(settings_cls, yaml_file=[f for f in files if f.exists()])
        # priority: init > env > yaml (later yaml files override earlier ones)
        return (init_settings, env_settings, yaml_src)


@lru_cache
def get_settings() -> Settings:
    return Settings()


def load_settings(**overrides: Any) -> Settings:
    return Settings(**overrides)
