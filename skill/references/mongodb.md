# MongoDB design for the Payment Mock Service (`mockdb`)

Contents: 1. Setup and import · 2. Seed collections · 3. Runtime collections ·
4. Transactions and outbox · 5. Query patterns

The mock owns `mockdb` alone; no other service writes to it (the stub
orchestrator only reads `payments`). Indexes and validators:
`assets/mongo/mongo-init.js`. Seed data: `assets/mongo/seed/*.json` (each
document has a natural `_id`, so imports are re-runnable).

## 1. Setup and import

MongoDB must be a replica set, because transactions need one. Single node,
local:

```bash
docker run -d --name mongo -p 27017:27017 mongo:8.2 --replSet rs0 --bind_ip_all
docker exec mongo mongosh --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"localhost:27017"}]})'
```

In docker compose, use the service name instead of `localhost` in
`rs.initiate`, and add `directConnection=true` when connecting from the host.

Create collections, validators and indexes, then import seed data:

```bash
mongosh "mongodb://localhost:27017/?replicaSet=rs0" --file db/mongo-init.js
for c in banks parties scenarios narratives message_formats; do
  mongoimport --uri "mongodb://localhost:27017/?replicaSet=rs0" --db mockdb \
    --collection "$c" --file "db/seed/$c.json" --jsonArray --mode upsert
done
```

The app's `payment-mock init-db` and `payment-mock seed` commands do the same
from Python (upsert by `_id`) so no Mongo tools are needed on the host.

## 2. Seed collections (reference data, edited by people)

| Collection | `_id` | Count | Purpose |
|---|---|---|---|
| `banks` | IFSC or BIC8 | 14 | fictional agents; banned/restricted codes have `screening_note` |
| `parties` | `P-…` | 23 | debtors/creditors with structured address, account, `ifsc_ref`, `bic_ref`, optional DOB/nationality, `tags`, optional `watchlist_ref` |
| `scenarios` | `SC-…` | 21 | catalog in `scenarios.md`; holds `expected` (never sent to Kafka) |
| `narratives` | `N-…` | 8 | clean remittance texts; `{n}` is replaced with a random number |
| `message_formats` | format | 4 | currencies, amount range, content type, free-text limits |

Example `scenarios` document:

```json
{
  "_id": "SC-L1-03", "name": "Banned intermediary bank", "category": "LEVEL_1_BASE",
  "formats": ["MT103", "PACS008"], "enabled": true,
  "debtor_party_id": "P-IN-ORG-004", "creditor_party_id": "P-RU-ORG-001",
  "debtor_agent_ref": null, "creditor_agent_ref": null, "intermediary_agent_ref": "BKSVRUMM",
  "narrative": "Payment for industrial pumps contract 7781", "instruction_for_next_agent": null,
  "amount": {"value": "182500.00", "currency": "USD"}, "format_overrides": {},
  "expected": {"validation": "VALID", "first_detected_stage": "STAGE_BASE", "triggering_rules": ["S1-R02"],
               "floors": ["G-02"], "review_tier": "OFFICER", "final_state": "REVIEW_PENDING_L3",
               "screening_outcome": "LIKELY_MATCH_REQUIRES_REVIEW", "likely_disposition": "REJECT",
               "security_event": false, "maps_to_test_case": "TC-05", "expected_issue_code": null,
               "rule_status": "PROPOSED_REQUIRES_CONFIRMATION"},
  "synthetic": true
}
```

`format_overrides` keys used by the seed: `debtor_party_id`,
`creditor_party_id` (swap a party for one format), `raw.beneficiary.ifsc`
(dotted path into the domestic raw JSON), `creditor_name_override` (MT103),
`omit_element` (pacs.008 path to drop). Implement these and reject unknown
keys at load time, so a typo in seed data fails loudly.

## 3. Runtime collections (written by the service)

### `payments` — one document per generated payment (source of truth for the mock)

```json
{
  "_id": "pay_01K7RQ8X2M…", "source_system": "MOCK", "txn_ref": "MT26101700000008",
  "format": "MT103", "scenario_id": "SC-L3-02", "category": "LEVEL_3_HUMAN_REVIEW",
  "batch_id": "bat_01K7RQ8X…", "expected": { "...copy of scenario.expected at generation time..." },
  "event": { "...the exact envelope published to Kafka..." },
  "validation": {"status": "VALID", "issues": []},
  "publish": {"outbox_id": "…", "status": "PUBLISHED", "partition": 1, "offset": 4521, "published_at": "…"},
  "duplicate_sent": false,
  "status": {"state": "REVIEW_PENDING_L2", "payment_version": 5, "disposition": null,
             "screening_outcome": "POTENTIAL_MATCH", "review_tier": "ANALYST", "updated_at": "…", "last_event_id": "…"},
  "status_history": [{"state": "RECEIVED", "payment_version": 1, "event_id": "…", "received_at": "…"}],
  "verification": {"expected_final_state": "REVIEW_PENDING_L2", "actual_state": "REVIEW_PENDING_L2", "match": true, "evaluated_at": "…"},
  "created_at": "…", "updated_at": "…", "synthetic": true
}
```

The `expected` copy keeps the report correct even if the scenario is edited
later. Indexes: unique `{source_system, txn_ref}`; `{batch_id}`;
`{status.state, updated_at}`; `{scenario_id, created_at}`;
`{category, format, created_at}`; `{verification.match}`; TTL 90 days on
`created_at` (demo data only).

### `outbox`
`{_id, payment_id, topic, key, event (full JSON), headers, status: PENDING|PUBLISHED|FAILED, attempts, last_error, created_at, published_at}`.
Indexes `{status, created_at}`, `{payment_id}`, TTL 7 days on `published_at`
(unpublished rows never expire).

### `batches`
`{_id: bat_…, trigger: SCHEDULE|ON_DEMAND, request_id?, tick_no, started_at, finished_at, planned: {NEFT: {...category counts}}, generated, published, failed_validation, errors[]}`.

### `generation_requests` (on-demand)
`{_id, requested_by, requested_at, idempotency_key?, spec: {formats, per_format_count, categories | scenario_ids, include_invalid}, batch_id, status}`.
A unique sparse index on `idempotency_key` stops a repeated CLI/API call from
generating twice.

### `processed_events`
`{consumer, event_id, processed_at}` unique on `{consumer, event_id}`; TTL 30 days.

### `orphan_statuses`
Status events for unknown payments: `{payment_id, txn_ref, event, received_at}`; TTL 30 days.

### `counters`
`{_id: "NEFT:20261017", seq}` for reference sequences (see message-formats.md §1).

## 4. Transactions and outbox

```python
def persist_payment(session, payment_doc, outbox_doc):
    db.payments.insert_one(payment_doc, session=session)   # unique txn_ref guards duplicates
    db.outbox.insert_one(outbox_doc, session=session)

with client.start_session() as s:
    s.with_transaction(lambda s: persist_payment(s, p, o),
                       write_concern=WriteConcern("majority"),
                       read_concern=ReadConcern("snapshot"))
publisher.publish(o)   # after commit; delivery callback updates outbox + payments.publish
```

`with_transaction` retries `TransientTransactionError` and
`UnknownTransactionCommitResult` for you. A `DuplicateKeyError` on `txn_ref`
means a bug in reference generation: log it and skip, never overwrite.

Unit tests can use `mongomock` behind a `UnitOfWork` interface (mongomock has
no transactions, so the test double runs the function without a session).
Integration tests use a real replica set via testcontainers.

## 5. Query patterns

| Need | Query | Index |
|---|---|---|
| Apply a status | `find_one({_id: payment_id})`, fallback `{source_system, txn_ref}` | `_id`, unique |
| Relay stale rows | `find({status: "PENDING", created_at: {$lt: now - 2s}}).limit(100)` | `{status, created_at}` |
| Report by category/format | aggregate on `{category, format, verification.match}` | `{category, format, created_at}` |
| Batch details | `find({batch_id})` | `{batch_id}` |
| Load catalog | `scenarios.find({enabled: true})`, all `banks`, `parties`, `narratives` (cache in memory, refresh on `seed`) | small collections |
