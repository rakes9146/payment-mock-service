from __future__ import annotations

import re
from datetime import datetime

from payment_mock import ids
from payment_mock.config import load_settings

D = datetime(2026, 10, 17, 9, 0, tzinfo=ids.IST)


def test_neft_utr_is_16_chars():
    ref = ids.neft_ref("FICT0001001", D, 1)
    assert ref == "FICTN26290000001" and len(ref) == 16


def test_rtgs_utr_is_22_chars():
    ref = ids.rtgs_ref("ZZBK0000101", D, 4)
    assert ref == "ZZBKR52026101700000004" and len(ref) == 22


def test_mt103_20_max_16():
    ref = ids.mt103_ref(D, 7)
    assert ref == "MT26101700000007" and len(ref) <= 16


def test_pacs008_txid():
    assert ids.pacs008_ref(D, 10) == "TX2026101700000010"
    assert ids.pacs008_msg_id("FICTINBB", D, 12) == "FICTINBB20261017000012"


def test_event_id_is_uuid7():
    assert re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", ids.event_id())


def test_uetr_is_uuid4():
    assert re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", ids.uetr())


def test_payment_id_pattern_and_timestamp_and_traceparent():
    assert re.fullmatch(r"pay_[0-9A-HJKMNP-TV-Z]{26}", ids.payment_id())
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", ids.utc_ts())
    assert re.fullmatch(r"00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]", ids.traceparent())


def test_settings_defaults_and_env_override(monkeypatch):
    s = load_settings()
    assert s.generation.interval_seconds == 10 and s.generation.per_format_count == 5
    assert s.producer.topic == "payments.inbound.v1" and s.consumer.group_id == "payment-mock-status"
    monkeypatch.setenv("MOCK__KAFKA__BOOTSTRAP_SERVERS", "broker:9093")
    monkeypatch.setenv("MOCK__GENERATION__PER_FORMAT_COUNT", "2")
    s = load_settings()
    assert s.kafka.bootstrap_servers == "broker:9093" and s.generation.per_format_count == 2
