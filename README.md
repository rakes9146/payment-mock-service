# Payment Mock Service

Synthetic payment generator for the sanctions-screening POC. It plays the bank's payment systems: every
`generation.interval_seconds` (default 10 s) it creates `generation.per_format_count` (default 5) payments for each of
**NEFT, RTGS, SWIFT MT103 and ISO 20022 pacs.008**, saves them to MongoDB, publishes them to Kafka
(`payments.inbound.v1`), and consumes the orchestrator's `payment.status.v1` replies to check outcomes against what each
scenario expects.

All data is fictional (`synthetic: true`) and every message is a simplified POC format (`simplified: true`).
The mock never screens anything and never talks to other services except over Kafka.

> The category definitions (CLEAN / LEVEL_1_BASE / LEVEL_2_ADVANCED / LEVEL_3_HUMAN_REVIEW / INVALID) are **proposed
> business rules awaiting confirmation**. They are stored as data in the `scenarios` collection, not in code. A category
> says where a signal is *first detected*, not how bad it is.

## Quick start (Docker)

```bash
docker compose -f docker/docker-compose.yml up --build            # mock + Kafka (KRaft) + Mongo (rs0)
STUB=true docker compose -f docker/docker-compose.yml up --build  # also run the TEST-ONLY stub orchestrator
```

**Automatic sending is OFF at start.** Open the Swagger console at **http://localhost:8090/docs** to send your own payments
or switch the timer on (see "Swagger test console" below), or start with `AUTO=true` to keep the old behaviour. With the timer on,
within ~35 s `mockdb.payments` holds 60+ payments and the same number of events are on `payments.inbound.v1`.
With the stub enabled, check the outcome:

```bash
docker compose -f docker/docker-compose.yml exec mock payment-mock report --strict
```

## Run locally

Python 3.12 is required.

```bash
uv venv --python 3.12 && uv pip install -e ".[dev]"      # or: python -m venv .venv && pip install -e ".[dev]"
cp .env.example .env                                      # settings are read from the environment, see below
# needs Kafka on localhost:9092 and Mongo as a replica set on localhost:27017 (compose: `up kafka kafka-init mongo`)
payment-mock run
```

`run` applies `init-db` and `seed` first (both idempotent; `--no-bootstrap` skips them).

### Tests

```bash
pytest                    # unit + contract, no network
pytest -m integration     # needs Docker (testcontainers Kafka + Mongo replica set)
pytest --cov=payment_mock # target >=85% on formats/, validation/, services/
ruff check src tests && mypy src
```

The pacs.008 XSD test is skipped unless `schemas/xsd/pacs.008.001.08.xsd` exists. The official XSD is free from
iso20022.org.

## Swagger test console (manual tests)

`payment-mock run` also starts a small web API (default port **8090**, `api:` in `config/config.yaml`). Open **http://localhost:8090/docs**.

| Call | What it does |
|---|---|
| `GET /api/v1/mock/generation` | is the automatic generator on, and at what rate |
| `POST /api/v1/mock/generation/enable` | switch the timer **on** (optional `interval_seconds`, `per_format_count`, `formats`) |
| `POST /api/v1/mock/generation/disable` | switch it **off** (it is off at start: `generation.enabled: false`) |
| `POST /api/v1/mock/generation/run-once` | one random batch right now, timer stays as it is |
| `POST /api/v1/mock/payments/custom` | **one payment you design**, any of `NEFT`, `RTGS`, `MT103`, `PACS008`, sent to `payments.inbound.v1` |
| `GET /api/v1/mock/payments/{payment_id}?wait_seconds=20` | the message that was sent and the states the orchestrator reported back |
| `GET /api/v1/mock/payments?origin=manual` | the latest payments |

`payments/custom` has four ready examples in the *Examples* drop-down (a NEFT near-match name, an RTGS, an MT103 with a place word, a pacs.008
with prompt-injection text). You choose the names, accounts, bank codes, amount and the **narrative** (the free text the AI reads); the service
builds the message with the same renderers and validators as the generator, wraps it in the same envelope and publishes it. A message that
fails format validation is refused with the reasons (`422`), unless `send_even_if_invalid` is true (to see how the orchestrator reacts to a bad one).
Leave the bank codes out to use seeded synthetic banks.

Typical manual test: send a payment, copy `payment_id`, call `GET /payments/{payment_id}?wait_seconds=30`, then search the same `payment_id` in the
audit trail or in LangSmith to see the AI steps. Hand-made payments are stored with `origin: MANUAL`, `category: CUSTOM` and no expected outcome, so
`payment-mock report` ignores them.

Set `MOCK__API__API_KEY` to require the header `X-API-Key`. It is a developer tool: it can inject payments, so do not expose it publicly.

## Configuration

`config/config.yaml` holds the defaults, `config/config.local.yaml` (git-ignored) overrides them, and environment
variables override both. The variable name is `MOCK__` + the section and key joined by `__`, for example
`MOCK__GENERATION__PER_FORMAT_COUNT=2`. Secrets (`MOCK__KAFKA__SASL_PASSWORD`, Mongo password in the URI) come only from
the environment. Use `MOCK_CONFIG=/path/extra.yaml` to layer one more file.

`app.run_mode` is `all`, `producer` or `consumer`, so the two sides can run in one process or separately.

### Against the Lightsail broker (SASL_SSL)

Only configuration changes:

```
MOCK__KAFKA__BOOTSTRAP_SERVERS=<kafka-host>:9093
MOCK__KAFKA__SECURITY_PROTOCOL=SASL_SSL
MOCK__KAFKA__SASL_MECHANISM=SCRAM-SHA-512
MOCK__KAFKA__SASL_USERNAME=payment-mock
MOCK__KAFKA__SASL_PASSWORD=<secret>
MOCK__KAFKA__SSL_CA_LOCATION=/run/secrets/kafka-ca.pem
```

ACLs needed: WRITE on `payments.inbound.v1`; READ on `payment.status.v1` and group `payment-mock-status`; WRITE on
`payment.status.dlq.v1`. The broker's `advertised.listeners` must be the address the mock connects to.

## CLI

| Command | What it does |
|---|---|
| `payment-mock run [--mode all\|producer\|consumer] [--no-bootstrap]` | Swagger API + scheduler (off until enabled) + outbox relay + status consumer (+ stub if enabled) |
| `payment-mock generate [--format NEFT ...] [--count N] [--category CLEAN] [--idempotency-key K]` | one on-demand batch; a repeated key does nothing |
| `payment-mock consume` | status consumer only |
| `payment-mock relay [--once]` | outbox relay only |
| `payment-mock init-db` | collections, validators, indexes (mirror of `db/mongo-init.js`) |
| `payment-mock seed` | upsert `db/seed/*.json` by `_id`; validates references and override keys first |
| `payment-mock report [--batch-id B] [--strict]` | expected vs actual per category and format |
| `payment-mock stub-orchestrator` | **TEST ONLY** fake orchestrator |

Seed with Mongo tools instead, if you prefer:

```bash
mongosh "mongodb://localhost:27017/?replicaSet=rs0" --file db/mongo-init.js
for c in banks parties scenarios narratives message_formats; do
  mongoimport --uri "mongodb://localhost:27017/?replicaSet=rs0" --db mockdb --collection "$c" \
    --file "db/seed/$c.json" --jsonArray --mode upsert
done
```

## How it works

```
scheduler tick ─▶ selector (round_robin | weighted) ─▶ draft_builder ─▶ renderer ─▶ validator ─▶ envelope + schema check
      │                                                                                               │
      │                    one Mongo transaction: payments + outbox(PENDING) ◀────────────────────────┘
      │                                      │ commit
      │                                      ▼
      │                          KafkaPublisher ──▶ payments.inbound.v1 (key = payment_id)
      │                                      │ delivery callback marks outbox PUBLISHED
      └── outbox relay re-publishes rows still PENDING after outbox.stale_after_seconds (same event_id)

payment.status.v1 ─▶ StatusConsumer ─▶ StatusService (dedupe by event_id, ignore lower payment_version,
                                        orphan_statuses, expected-vs-actual) ─▶ commit offset after the Mongo write
                         └ poison message ─▶ payment.status.dlq.v1, then commit
```

Guarantees and rules:

- **No test labels in Kafka.** Scenario id, category and expected outcome live only in MongoDB. The payload schema forbids
  those keys and a test asserts it.
- **Persist first, then publish.** A crash can cause a delayed duplicate, never a lost payment.
- **No unintended duplicates.** Unique index on `{source_system, txn_ref}`, sequence counters in MongoDB, idempotent
  producer. Deliberate duplicates come only from `generation.duplicate_rate`.
- **Validate before persisting.** A non-`INVALID` payment that fails validation is a generator bug: logged, counted and not
  sent. `INVALID` scenarios must fail with their expected issue code and are sent only with `generation.include_invalid`.
- **Contracts.** `contracts/schemas` and `contracts/samples` are shared with the Java and Python services. Do not rename or
  drop fields without asking the orchestrator team.

The report grades a payment on the **first** terminal or review-pending status it receives. Later statuses after a human
decision are stored but not graded.

### Stub orchestrator (test only)

`stub-orchestrator` (or `MOCK__STUB_ORCHESTRATOR__ENABLED=true`) reads each scenario's expected outcome from `mockdb` and
publishes a status sequence (`RECEIVED` → `BASE_SCREENING` → … → expected state) with producer
`stub-orchestrator@1.0.0`. It prints a loud warning at start and is off by default. Never run it beside the real
orchestrator.

## Adding a scenario

1. Add any new party or bank to `db/seed/parties.json` / `banks.json` (`synthetic: true`).
2. Add the scenario to `db/seed/scenarios.json`: `category`, `formats`, party and agent references, and a full `expected`
   block. Keep `rule_status: PROPOSED_REQUIRES_CONFIRMATION`. Allowed `format_overrides` keys are `debtor_party_id`,
   `creditor_party_id`, `creditor_name_override` (MT103), `omit_element` (pacs.008) and `raw.<dotted.path>` (NEFT/RTGS);
   anything else fails at load time.
3. Run `payment-mock seed`, then `pytest` (referential integrity, clean-name guard, render + validate, trigger presence).
4. Never put scenario data into the Kafka payload.

## Layout

```
config/  contracts/  db/  docker/  src/payment_mock/  tests/
src/payment_mock: cli, config, runtime, scheduler, ids, logging
  domain/ scenarios/ formats/ validation/ messaging/ persistence/ services/ reporting/ stub/
```
