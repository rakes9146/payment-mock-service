---
name: payment-mock-service
description: Build, extend or debug the Payment Mock Service for the sanctions screening POC — a Python app that generates synthetic NEFT, RTGS, SWIFT MT103 and ISO 20022 pacs.008 payments on a schedule, persists them in MongoDB, publishes them to Kafka for the screening orchestrator, and consumes screening status responses correlated by payment_id / transaction reference. Use this skill whenever the user mentions the mock service, dummy or synthetic payments, test transactions for sanctions screening, payment generators, NEFT/RTGS/MT103/pacs.008 sample messages, the payments.inbound or payment.status Kafka topics, or the mockdb MongoDB collections — even if they don't say "mock" explicitly.
---

# Payment Mock Service (sanctions screening POC)

You are working as a senior Python developer on one service of a larger
sanctions-screening platform. This service plays the part of the bank's
payment systems: it creates realistic-looking but **entirely synthetic**
payments, sends them into screening over Kafka, and records what screening
decided so the team can check the platform against expected outcomes.

Read this file fully before writing code. Load a reference file only when the
step you are on needs it (each section says which one).

## 1. What the service does

1. On start, every `generation.interval_seconds` (default **10 s**) it
   generates `generation.per_format_count` (default **5**) payments **for each**
   of the four formats: NEFT, RTGS, SWIFT MT103, ISO 20022 pacs.008.
   Default tick = 20 payments.
2. Each payment is built from a **scenario** in MongoDB. Scenarios belong to
   one of these categories (see `references/scenarios.md` for meaning, catalog
   and expected outcomes):
   - `CLEAN` — good transaction, no sanctions signal.
   - `LEVEL_1_BASE` — signal the **Base Check** (deterministic rules) catches:
     restricted IFSC, banned BIC, exact listed name, sanctioned country code,
     stripped fields.
   - `LEVEL_2_ADVANCED` — signal only the **Advanced Check** catches (fuzzy,
     phonetic, transliterated names) and that should clear without a human.
   - `LEVEL_3_HUMAN_REVIEW` — signal that needs context reading and ends in a
     human review queue (location words in narrative, near-match names,
     concealment wording, prompt-injection text).
   - `INVALID` — deliberately malformed payments (off by default).
3. Each payment is validated against its format rules, saved to MongoDB together
   with an outbox row in **one transaction**, then published to Kafka topic
   `payments.inbound.v1` (key = `payment_id`).
4. A consumer reads `payment.status.v1` from the orchestrator, updates the
   payment's status by `payment_id` (falling back to `txn_ref`), keeps the
   status history, and compares the final state with the scenario's expected
   outcome.
5. Producer and consumer are independently configurable and can run in one
   process or separately.

The category names describe **where a signal is first detected**, not how bad
it is. A `LEVEL_1_BASE` hit (e.g. a banned BIC) still ends with an L3 officer,
because policy SCP-2.2 says only an officer can reject or block. Keep this
distinction in code, docs and reports. The level definitions are **proposed
business rules awaiting confirmation** — store them as data (scenarios
collection), never hard-code them in logic.

### Non-goals
- The mock never screens anything and never decides a sanctions outcome.
- It never calls other services over HTTP. Kafka is the only interface to the
  platform (architecture rule: core services talk only via Kafka).
- No real people, companies, banks, accounts or sanctions records. Every
  generated record carries `synthetic: true`.

## 2. Hard rules (and why)

- **Never leak test labels into Kafka.** Scenario ID, category and expected
  outcome stay in MongoDB only. If they travelled in the event, the screening
  services (including the LLM) could read the answer key and the test would
  prove nothing. A unit test must assert the published payload contains no
  `scenario`, `category` or `expected` keys.
- **Persist first, then publish (transactional outbox).** The payment document
  and its outbox row are written in one MongoDB transaction; the event is
  published right after commit; a relay re-publishes any outbox row still
  unpublished after `outbox.stale_after_seconds`. This means a crash can cause a
  *delayed duplicate* but never a lost payment. MongoDB must run as a replica
  set (`rs0`, single node is fine) because transactions need one.
- **No unintended duplicate payments.** Unique index on
  `{source_system, txn_ref}`; idempotent Kafka producer (`enable.idempotence=true`,
  `acks=all`). The only duplicates sent are deliberate ones from
  `generation.duplicate_rate` (default 0), which re-publish the *same event*.
- **Contracts are shared with Java and Python services.** The envelope and
  payload shapes in `assets/schemas/` and `assets/samples/` are the contract.
  Do not rename or drop fields. If a change is needed, stop and ask the user,
  because the orchestrator team depends on them.
- **Validate before persisting.** A non-`INVALID` scenario that fails its own
  format validation is a generator bug: log it, count it, don't send it. An
  `INVALID` scenario must fail validation (assert this) and is sent only when
  `generation.include_invalid=true`.
- **Times in UTC**, RFC 3339 with milliseconds and `Z` in events. Use India time
  only where a message format expects it (e.g. pacs.008 `CreDtTm` may carry
  `+05:30`).

## 3. Tech stack

Python **3.12**. Choose these libraries unless the user says otherwise:

| Concern | Library | Why |
|---|---|---|
| Kafka | `confluent-kafka` | librdkafka-based, maintained, idempotent producer, SASL_SSL for the Lightsail broker |
| MongoDB | `pymongo` (sync) | transactions, change-free simple API; matches sync Kafka client |
| Models, validation | `pydantic` v2 | format models with field validators |
| Config | `pydantic-settings` (YAML + env override) | one typed `Settings` object |
| XML (pacs.008) | `lxml` | build, well-formedness, optional XSD validation |
| Contract checks | `jsonschema` | validate every event against `assets/schemas` |
| IDs | `python-ulid` (payment_id), `uuid-utils` (UUIDv7 event_id) | sortable IDs |
| Synthetic variety | `Faker` (`en_IN`) | amounts, references, extra clean names |
| Name collision guard | `rapidfuzz` | prove clean names never look like watchlist names |
| CLI | `typer` | `run`, `generate`, `consume`, `relay`, `report`, … |
| Logging | `structlog` (JSON) | correlation by `payment_id` |
| Retries | `tenacity` | Mongo / Kafka transient errors |
| Tests | `pytest`, `pytest-cov`, `mongomock`, `hypothesis`, `time-machine`, `testcontainers[kafka,mongodb]` | unit + integration |
| Quality | `ruff`, `mypy` | |

Use `pyproject.toml` (hatchling or setuptools) and pin versions in a lock or
`requirements.txt` after the first successful install.

## 4. Project layout

Create exactly this structure (add files if needed, don't reshuffle):

```
payment-mock-service/
├── pyproject.toml
├── README.md
├── .env.example
├── config/
│   ├── config.yaml              # defaults (see §5)
│   └── config.local.yaml        # local overrides (git-ignored)
├── contracts/                   # copied from this skill's assets/
│   ├── schemas/*.schema.json
│   └── samples/{inbound,responses}/*.json
├── db/
│   ├── mongo-init.js            # from assets/mongo/
│   └── seed/*.json              # from assets/mongo/seed/
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yml       # kafka (KRaft, 1 broker), mongo (rs0), kafka-init, mock
├── src/payment_mock/
│   ├── __init__.py
│   ├── cli.py                   # typer entrypoint
│   ├── config.py                # Settings (pydantic-settings)
│   ├── logging.py
│   ├── ids.py                   # payment_id, event_id, txn_ref per format, UETR, MsgId
│   ├── domain/
│   │   ├── enums.py             # Format, Category, Stage, ReviewTier, PaymentState
│   │   ├── models.py            # Bank, Party, Scenario, Expected, PaymentDraft, StatusUpdate
│   │   └── draft_builder.py     # scenario + parties + banks -> PaymentDraft
│   ├── scenarios/
│   │   ├── catalog.py           # load/cache seed collections from Mongo
│   │   └── selector.py          # round_robin | weighted category selection
│   ├── formats/
│   │   ├── base.py              # FormatRenderer protocol: render(draft) -> RawMessage
│   │   ├── neft.py  rtgs.py  mt103.py  pacs008.py
│   ├── validation/
│   │   ├── errors.py            # ValidationIssue(code, field, message)
│   │   ├── field_rules.py       # IFSC, BIC, SWIFT x-charset, line limits, amounts
│   │   ├── format_validators.py # per format validate(raw) -> list[ValidationIssue]
│   │   └── contract.py          # jsonschema validation of envelopes
│   ├── messaging/
│   │   ├── kafka_config.py      # Settings -> librdkafka dicts
│   │   ├── envelope.py          # build_envelope(...)
│   │   ├── producer.py          # KafkaPublisher (delivery callbacks, flush)
│   │   ├── consumer.py          # StatusConsumer (manual commit after DB write)
│   │   └── outbox_relay.py
│   ├── persistence/
│   │   ├── mongo.py             # client, transaction helper (with_transaction)
│   │   └── repositories.py      # Payment, Outbox, Batch, ProcessedEvent, Catalog repos
│   ├── services/
│   │   ├── generation_service.py  # one tick / one on-demand batch
│   │   └── status_service.py      # apply status idempotently, expected vs actual
│   ├── scheduler.py             # fixed-rate loop, graceful SIGINT/SIGTERM
│   ├── reporting/report.py      # expected vs actual summary
│   └── stub/orchestrator_stub.py  # TEST-ONLY fake orchestrator (see §8)
└── tests/
    ├── conftest.py
    ├── unit/ …
    ├── contract/ …
    └── integration/ …           # @pytest.mark.integration (testcontainers)
```

## 5. Configuration

One YAML file, every key overridable by environment variables with prefix
`MOCK__` and `__` as nesting separator (e.g. `MOCK__KAFKA__BOOTSTRAP_SERVERS`).
Secrets (SASL password, Mongo password) come only from env. Defaults:

```yaml
app:
  name: payment-mock
  instance_id: mock-1
  run_mode: all            # all | producer | consumer
  log_level: INFO
generation:
  enabled: true
  interval_seconds: 10
  per_format_count: 5
  formats: [NEFT, RTGS, MT103, PACS008]
  category_mode: round_robin   # round_robin | weighted
  round_robin_plan: [CLEAN, CLEAN, LEVEL_1_BASE, LEVEL_2_ADVANCED, LEVEL_3_HUMAN_REVIEW]
  weights: {CLEAN: 0.4, LEVEL_1_BASE: 0.2, LEVEL_2_ADVANCED: 0.2, LEVEL_3_HUMAN_REVIEW: 0.2, INVALID: 0.0}
  include_invalid: false
  duplicate_rate: 0.0          # 0..1, re-publish same event to test dedupe
  random_seed: null            # set for reproducible runs
  max_ticks: null              # stop after N ticks (null = forever)
kafka:
  bootstrap_servers: localhost:9092
  client_id: payment-mock
  security_protocol: PLAINTEXT # SASL_SSL on Lightsail
  sasl_mechanism: SCRAM-SHA-512
  sasl_username: null
  ssl_ca_location: null
producer:
  enabled: true
  topic: payments.inbound.v1
  acks: all
  enable_idempotence: true
  linger_ms: 0                 # hot path: don't batch-wait (Kafka 4 default is 5)
  compression_type: none
  delivery_timeout_ms: 30000
  flush_timeout_seconds: 10
consumer:
  enabled: true
  topic: payment.status.v1
  group_id: payment-mock-status
  auto_offset_reset: earliest
  enable_auto_commit: false    # commit only after the Mongo write succeeds
  session_timeout_ms: 45000
  max_poll_interval_ms: 300000
  poll_timeout_seconds: 1.0
  dlq_topic: payment.status.dlq.v1
outbox:
  relay_interval_seconds: 2
  stale_after_seconds: 2
  batch_size: 100
mongo:
  uri: mongodb://localhost:27017/?replicaSet=rs0
  database: mockdb
  server_selection_timeout_ms: 5000
stub_orchestrator:
  enabled: false               # TEST ONLY
  delay_ms: 200
```

Round-robin with the default plan guarantees every tick contains, for each
format, 2 clean payments and 1 of each level. Weighted mode is random but
reproducible when `random_seed` is set.

## 6. Message formats

Read `references/message-formats.md` before writing `formats/` or
`validation/`. Summary:

| Format | `raw_message` in payload | content_type | Notes |
|---|---|---|---|
| NEFT | JSON object (SFMS-inspired, simplified) | `application/json` | domestic, INR, IFSC only |
| RTGS | JSON object (SFMS-inspired, simplified) | `application/json` | domestic, INR, min ₹2,00,000 |
| MT103 | text string, blocks 1–4 | `text/x-swift-mt` | legacy/contingency format; 35-char lines |
| PACS008 | XML string, `pacs.008.001.08` | `application/xml` | CBPR+-style subset |

All four are **simplified POC messages, not production-valid**; every payload
carries `simplified: true` and `synthetic: true`.

## 7. Kafka contract

Read `references/kafka-contracts.md` before writing `messaging/`. Key points:
- Outbound topic `payments.inbound.v1`, key `payment_id`, event type
  `PaymentSubmitted`, standard envelope (`assets/schemas/event-envelope.schema.json`).
- Inbound topic `payment.status.v1`, event type `PaymentStatusChanged`, carries
  `state`, `disposition`, `screening_outcome`, `payment_version`, `txn_ref`.
- Consumer idempotency: `processed_events` unique on `{consumer, event_id}`;
  ignore a status whose `payment_version` ≤ the stored one (out-of-order).
- Poison messages (fail schema) go to `payment.status.dlq.v1` with original
  topic/partition/offset, then the offset is committed.
- Copy `assets/samples/` into `contracts/samples/` — they are the reference
  payloads for the other services and are used by contract tests.

## 8. MongoDB

Read `references/mongodb.md` before writing `persistence/`. Database `mockdb`:
- **Seed (reference) collections** imported from `assets/mongo/seed/`:
  `banks`, `parties`, `scenarios`, `narratives`, `message_formats`.
- **Runtime collections** created by `db/mongo-init.js`:
  `payments`, `outbox`, `batches`, `generation_requests`, `processed_events`,
  `orphan_statuses`, `counters` (daily reference sequences).
- Provide a `seed` CLI command that upserts the seed files (same result as
  `mongoimport --mode upsert`) and an `init-db` command that applies indexes
  and validators idempotently.

The **stub orchestrator** (`stub/orchestrator_stub.py`, CLI
`stub-orchestrator`) is a test-only tool: it consumes `payments.inbound.v1`,
looks up the scenario's expected outcome in `mockdb`, and publishes a
`payment.status.v1` sequence (`RECEIVED` → `BASE_SCREENING` → … → expected
state). It lets the mock be demonstrated end to end before the real
orchestrator exists. Print a loud warning when it starts and never enable it
by default.

## 9. Build order

Work in these steps. After each step run the tests for it and show the user
the result before moving on. Ask before deviating from the contract or layout.

1. **Scaffold**: pyproject, layout, ruff/mypy/pytest config, `config.py` with
   the §5 schema, structlog setup, `.env.example`.
2. **Domain + IDs**: enums, pydantic models, `ids.py`. Tests for ID formats
   (NEFT UTR 16 chars, RTGS UTR 22 chars, MT103 `:20:` ≤16, UUIDv7, UETR v4).
3. **Seed + catalog**: copy assets into `contracts/` and `db/`; `seed`,
   `init-db` commands; `CatalogRepository` loads banks/parties/scenarios;
   referential-integrity test (every party/bank a scenario references exists).
4. **Renderers + validators** for all four formats, one at a time. For every
   enabled scenario × applicable format: render → validate → zero issues
   (or ≥1 issue for `INVALID`). Compare rendered output with
   `contracts/samples/inbound/*.json` structure.
5. **Envelope + contract validation**: `build_envelope`; every event validates
   against `contracts/schemas`; no-test-label-leak test.
6. **Persistence + outbox**: repositories, `with_transaction` helper, unique
   index handling, relay.
7. **Producer**: `KafkaPublisher`, delivery callback marks outbox row
   `PUBLISHED`; failures leave it `PENDING` for the relay.
8. **Generation service + scheduler**: tick = for each format, N payments by
   selector plan; batch document per tick; graceful shutdown flushes producer.
9. **Consumer + status service**: idempotent apply, out-of-order guard,
   expected-vs-actual on terminal states, DLQ, orphan statuses.
10. **Stub orchestrator + report**: `report` CLI prints per-category and
    per-format pass/fail and mismatches.
11. **Docker**: Dockerfile (non-root, slim), compose with Kafka (KRaft,
    single broker), Mongo (`--replSet rs0` + init), `kafka-init` creating topics
    (3 partitions; `payment.status.dlq.v1` 1 partition), mock service.
12. **README**: run locally, run against Lightsail Kafka (SASL_SSL), import
    seed with `mongoimport`, CLI reference, how to add a scenario.

## 10. Tests that must exist

Unit (no network):
- Each renderer output passes its validator for every enabled scenario.
- MT103: block structure regex; `:20:` ≤16 chars; `:32A:` = `YYMMDD` + ISO
  currency + amount with comma decimal; every line ≤35 chars and only SWIFT
  x-charset; `:50K:`/`:59:` ≤4 lines; `:70:` ≤4 lines; `:72:` ≤6 lines;
  block 3 `{121:}` is a UUIDv4.
- pacs.008: well-formed; namespace `urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08`;
  required elements present; `NbOfTxs=1`; amount decimals match currency;
  `RmtInf/Ustrd` ≤140 chars; if `schemas/xsd/pacs.008.001.08.xsd` exists,
  XSD-validate (otherwise skip with a clear reason).
- NEFT/RTGS: IFSC regex `^[A-Z]{4}0[A-Z0-9]{6}$`; INR only; RTGS ≥ 200000.00;
  remittance ≤140 chars; amount > 0 with 2 decimals.
- Envelope validates against JSON Schema; `correlation_id == payment_id`;
  Kafka key == `payment_id`; timestamp format; **no test-label leak**.
- Selector: round-robin tick covers every category for every format; weighted
  with seed is reproducible.
- Clean-name guard: every `CLEAN` party name, normalised (upper-case, legal
  forms dropped), has Jaro-Winkler < 0.85 against every watchlist name and alias
  listed in `references/scenarios.md`.
- Trigger presence: each hit scenario's rendered message contains its intended
  trigger (banned BIC in an agent field, restricted IFSC, listed name, keyword…).
- `INVALID` scenarios fail validation with the expected issue code.
- Status service: duplicate `event_id` ignored; lower `payment_version` ignored;
  unknown `payment_id` → `orphan_statuses`; terminal state → `expected_vs_actual`.
- Outbox: commit then publish failure leaves `PENDING`; relay publishes it once.

Integration (`-m integration`, testcontainers Kafka + Mongo replica set):
- One tick end to end with the stub orchestrator: 20 payments in `mockdb`,
  20 events on the topic, statuses applied, report shows 100% match.
- Crash simulation: kill after commit before publish → relay delivers; consumer
  sees the event once per payment_id after dedupe.

Target ≥85% line coverage on `formats/`, `validation/`, `services/`.

## 11. Acceptance criteria

- `docker compose up` → within 35 s at least 60 payments exist in
  `mockdb.payments` and on `payments.inbound.v1`, all schema-valid.
- With `stub_orchestrator.enabled=true`, `payment-mock report` shows every
  scenario's expected final state reached.
- Stopping and restarting the service loses no payment and creates no duplicate
  `txn_ref`.
- Switching `kafka.*` to the Lightsail broker needs only config/env changes.
- `pytest` (unit + contract) passes; `pytest -m integration` passes with Docker.

## 12. Reference files

| File | Read when |
|---|---|
| `references/scenarios.md` | building scenarios, selector, clean-name guard, report |
| `references/message-formats.md` | writing renderers and validators |
| `references/kafka-contracts.md` | writing envelope, producer, consumer, DLQ, stub |
| `references/mongodb.md` | writing persistence, seed, init-db |
| `assets/schemas/*.json` | contract validation code and tests |
| `assets/samples/inbound/*.json` | expected shape of each format's event |
| `assets/samples/responses/*.json` | status, DLQ events the consumer handles |
| `assets/mongo/seed/*.json`, `assets/mongo/mongo-init.js` | seed data and DB setup |
