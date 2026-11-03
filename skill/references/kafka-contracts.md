# Kafka contracts for the Payment Mock Service

Contents: 1. Topics · 2. Envelope · 3. Outbound PaymentSubmitted ·
4. Inbound PaymentStatusChanged · 5. Producer · 6. Consumer · 7. DLQ ·
8. Stub orchestrator · 9. Lightsail settings

These contracts are shared with the Java orchestrator and other services
(architecture document v2.0, §8). Schemas: `assets/schemas/`. Samples:
`assets/samples/` with `assets/samples/index.json` listing topic, key and
scenario for each file.

## 1. Topics used by the mock

| Topic | Direction | Key | Partitions (POC) | Retention | Consumer group |
|---|---|---|---|---|---|
| `payments.inbound.v1` | mock → orchestrator | `payment_id` | 3 | 7 d | `orch-inbound` (orchestrator); `stub-orchestrator` (test only) |
| `payment.status.v1` | orchestrator → mock, review | `payment_id` | 3 | 30 d | `payment-mock-status` |
| `payment.status.dlq.v1` | mock consumer → ops | original key | 1 | 30 d | — |

Keying by `payment_id` keeps all events of one payment on one partition, so
the consumer sees them in order.

## 2. Standard envelope

Every event (both directions) uses this envelope
(`event-envelope.schema.json`):

| Field | Rule |
|---|---|
| `event_id` | UUIDv7, unique per event (retries of the *same* event reuse it) |
| `event_type` | `PaymentSubmitted`, `PaymentStatusChanged`, `DeadLettered` |
| `event_version` | integer major version (1) |
| `correlation_id` | equals `payment_id` for the whole lifecycle |
| `causation_id` | `event_id` of the triggering event; `null` for PaymentSubmitted |
| `payment_id` | `pay_` + ULID, created by the mock |
| `screening_request_id` | `null` from the mock |
| `producer` | `payment-mock@<semver>` |
| `timestamp` | RFC 3339 UTC, milliseconds, `Z` — e.g. `2026-10-17T04:01:00.001Z` |
| `schema_version` | payload schema semver (`1.0.0`) |
| `trace_context.traceparent` | W3C traceparent |
| `payload` | event-specific |

Kafka headers (in addition, for tooling): `event_type`, `schema_version`,
`content-type: application/json`, `x-synthetic: true`, `traceparent`.

## 3. Outbound: `PaymentSubmitted` on `payments.inbound.v1`

Schema `payments.inbound.v1.schema.json`. Payload:

| Field | Notes |
|---|---|
| `source_system` | always `MOCK`; with `txn_ref` forms the orchestrator's dedupe key |
| `txn_ref` | format-specific reference (see message-formats.md) |
| `format` | `NEFT`, `RTGS`, `MT103`, `PACS008` |
| `format_version` | `POC-NEFT-1.0`, `POC-RTGS-1.0`, `POC-MT103-1.0`, `pacs.008.001.08` |
| `channel` | `DOMESTIC` (NEFT, RTGS) or `CROSS_BORDER` |
| `direction` | `OUTWARD` when the debtor is in IN, else `INWARD` |
| `amount` | `{value: "182500.00", currency: "USD"}` — convenience copy; the raw message is authoritative |
| `content_type` | `application/json`, `text/x-swift-mt`, `application/xml` |
| `raw_message` | JSON object (NEFT/RTGS) or string (MT103, XML) |
| `batch_id` | the generation tick or on-demand batch |
| `synthetic`, `simplified` | always `true` |

The schema **forbids** `scenario`, `scenario_id`, `category`, `expected`,
`expected_outcome`, `test_case` in the payload. The orchestrator must not be
able to see the answer key.

Samples (one per format, across categories):

| File | Format | Scenario | Expected final state |
|---|---|---|---|
| `inbound/neft_clean.json` | NEFT | SC-CLN-01 | RELEASED |
| `inbound/neft_level2_transliteration.json` | NEFT | SC-L2-01 (TC-02) | RELEASED |
| `inbound/neft_level1_restricted_ifsc.json` | NEFT | SC-L1-01 | REVIEW_PENDING_L3 |
| `inbound/rtgs_clean.json` | RTGS | SC-CLN-02 | RELEASED |
| `inbound/rtgs_level1_listed_entity.json` | RTGS | SC-L1-02 (TC-03) | REVIEW_PENDING_L3 |
| `inbound/rtgs_level3_location_word.json` | RTGS | SC-L3-01 | REVIEW_PENDING_L2 |
| `inbound/mt103_clean.json` | MT103 | SC-CLN-03 | RELEASED |
| `inbound/mt103_level3_tehran_street.json` | MT103 | SC-L3-02 (TC-04) | REVIEW_PENDING_L2 |
| `inbound/mt103_level3_concealment.json` | MT103 | SC-L3-05 | REVIEW_PENDING_L2 |
| `inbound/pacs008_clean.json` | PACS008 | SC-CLN-04 | RELEASED |
| `inbound/pacs008_level1_banned_intermediary.json` | PACS008 | SC-L1-03 (TC-05) | REVIEW_PENDING_L3 |
| `inbound/pacs008_level2_transliteration.json` | PACS008 | SC-L2-02 | RELEASED |
| `inbound/pacs008_level3_injection_near_match.json` | PACS008 | SC-L3-03 (TC-06) | REVIEW_PENDING_L3 |

The scenario column comes from `index.json` (a test aid), not from the event.

## 4. Inbound: `PaymentStatusChanged` on `payment.status.v1`

Schema `payment.status.v1.schema.json`. The orchestrator publishes one event
per state change.

| Field | Notes |
|---|---|
| `txn_ref`, `source_system` | **proposed addition** to the architecture contract so consumers can correlate by transaction reference; orchestrator team to confirm |
| `state` | `RECEIVED`, `VALIDATION_FAILED`, `BASE_SCREENING`, `ADVANCED_SCREENING`, `AI_SCREENING`, `SCREENING_INCOMPLETE`, `REVIEW_PENDING_L2`, `REVIEW_PENDING_L3`, `RFI_PENDING`, `RELEASED`, `REJECTED`, `BLOCKED`, `PROCESSING_ERROR` |
| `previous_state` | state before this change |
| `is_terminal` | true for RELEASED, REJECTED, BLOCKED, VALIDATION_FAILED |
| `disposition` | `RELEASE`, `RFI`, `REJECT`, `BLOCK` or null |
| `reason_code` | `RR04` (reject), `SANCTIONS_BLOCK`, `RFI_RAISED`, validation code, or null |
| `screening_outcome` | `NO_MATCH_IDENTIFIED`, `POTENTIAL_MATCH`, `LIKELY_MATCH_REQUIRES_REVIEW`, `INCONCLUSIVE`, `CONFIRMED_MATCH_AFTER_AUTHORIZED_REVIEW` or null |
| `review_tier` | `NONE`, `ANALYST`, `OFFICER` or null |
| `payment_version` | monotonically increasing per payment — the out-of-order guard |
| `alert_id`, `applied_decision_id` | references for display |

Samples: `responses/payment_status_received.json`, `_released.json`,
`_released_after_ai.json`, `_review_pending_l2.json`, `_review_pending_l3.json`,
`_rfi_pending.json`, `_blocked.json`, `_rejected.json`,
`_validation_failed.json`.

## 5. Producer (`messaging/producer.py`)

librdkafka config built from settings:

```python
{
  "bootstrap.servers": s.kafka.bootstrap_servers,
  "client.id": f"{s.kafka.client_id}-{s.app.instance_id}",
  "acks": s.producer.acks,                       # "all"
  "enable.idempotence": s.producer.enable_idempotence,  # true
  "linger.ms": s.producer.linger_ms,             # 0
  "compression.type": s.producer.compression_type,
  "delivery.timeout.ms": s.producer.delivery_timeout_ms,
  # + security.protocol / sasl.* / ssl.ca.location when configured
}
```

Flow per payment: commit Mongo transaction (payment + outbox `PENDING`) →
`produce(topic, key=payment_id, value=json, headers=…, on_delivery=cb)` →
`poll(0)` → callback marks the outbox row `PUBLISHED` (with partition/offset)
or records the error and leaves it `PENDING`. `flush()` at the end of each tick
and on shutdown. The relay re-publishes `PENDING` rows older than
`outbox.stale_after_seconds` using the **stored** event JSON, so the
`event_id` stays the same and consumers can dedupe.

Deliberate duplicates (`generation.duplicate_rate`): re-produce the same stored
event (same `event_id`, same `txn_ref`) and mark `payments.duplicate_sent=true`.

## 6. Consumer (`messaging/consumer.py`)

```python
{
  "bootstrap.servers": …, "group.id": s.consumer.group_id,
  "auto.offset.reset": s.consumer.auto_offset_reset,
  "enable.auto.commit": False,
  "session.timeout.ms": s.consumer.session_timeout_ms,
  "max.poll.interval.ms": s.consumer.max_poll_interval_ms,
  "partition.assignment.strategy": "cooperative-sticky",
  "group.instance.id": s.app.instance_id,   # static membership, fewer rebalances
}
```

Per message:
1. Parse JSON and validate against `payment.status.v1.schema.json`. Failure →
   DLQ (§7), commit, continue.
2. In one Mongo transaction:
   - insert `processed_events {consumer, event_id}`; duplicate key → already
     done, skip to commit;
   - find the payment by `_id = payment_id`, else by `{source_system, txn_ref}`;
     not found → insert into `orphan_statuses` (another producer's payment or a
     late event after cleanup);
   - if `payment_version` ≤ stored `status.payment_version` → append to history
     with `ignored_out_of_order: true`, don't change current status;
   - else set `status.*`, push to `status_history`, and when the state is
     terminal or review-pending and `verification` is unset, write
     `verification {expected_final_state, actual_state, match, evaluated_at}`.
3. `consumer.commit(message, asynchronous=False)` only after the transaction
   succeeds. Transient Mongo errors: retry with tenacity (3 attempts,
   exponential); still failing → stop consuming (don't commit), log, and let
   the container restart. Never DLQ a message just because Mongo is down.

## 7. Dead-letter (`payment.status.dlq.v1`)

`DeadLettered` envelope (`dead-letter.v1.schema.json`) with
`original_topic`, `original_partition`, `original_offset`, `consumer_group`,
`error_class` (`SCHEMA_VALIDATION`, `JSON_DECODE`, `UNKNOWN_EVENT_TYPE`),
`error_detail`, `attempts`, `retryable`, `original_value_base64`. Key = original
key (or `null` if absent). Sample: `responses/dead_letter_payment_status.json`.

## 8. Stub orchestrator (test only)

Consumes `payments.inbound.v1` (group `stub-orchestrator`), validates the
envelope, looks up the payment in `mockdb.payments` to find the scenario's
`expected`, waits `stub_orchestrator.delay_ms`, then publishes
`PaymentStatusChanged` events with increasing `payment_version`:

| expected.final_state | Published sequence |
|---|---|
| RELEASED (CLEAN) | RECEIVED → BASE_SCREENING → RELEASED |
| RELEASED (LEVEL_2) | RECEIVED → BASE_SCREENING → ADVANCED_SCREENING → AI_SCREENING → RELEASED |
| REVIEW_PENDING_L2/L3 (LEVEL_1) | RECEIVED → BASE_SCREENING → REVIEW_PENDING_* |
| REVIEW_PENDING_L2/L3 (LEVEL_3) | RECEIVED → BASE_SCREENING → ADVANCED_SCREENING → AI_SCREENING → REVIEW_PENDING_* |
| VALIDATION_FAILED | RECEIVED → BASE_SCREENING → VALIDATION_FAILED |

`producer` in these events is `stub-orchestrator@1.0.0` so they can never be
confused with the real orchestrator's events.

## 9. Lightsail broker settings

Only configuration changes:

```
MOCK__KAFKA__BOOTSTRAP_SERVERS=<kafka-host>:9093
MOCK__KAFKA__SECURITY_PROTOCOL=SASL_SSL
MOCK__KAFKA__SASL_MECHANISM=SCRAM-SHA-512
MOCK__KAFKA__SASL_USERNAME=payment-mock
MOCK__KAFKA__SASL_PASSWORD=<secret>
MOCK__KAFKA__SSL_CA_LOCATION=/run/secrets/kafka-ca.pem
```

ACLs the mock needs: WRITE on `payments.inbound.v1`; READ on
`payment.status.v1` and group `payment-mock-status`; WRITE on
`payment.status.dlq.v1`. The broker's `advertised.listeners` must use the
address the mock connects to.
