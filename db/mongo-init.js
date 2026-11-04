// mongo-init.js — idempotent setup for the Payment Mock Service database (mockdb).
// Run with:  mongosh "$MONGO_URI" --file mongo-init.js
// Requires MongoDB running as a replica set (rs0) because the service uses transactions.

const dbName = (typeof process !== "undefined" && process.env.MOCK_DB_NAME) || "mockdb";
const mdb = db.getSiblingDB(dbName);

function ensureCollection(name, validator) {
  const exists = mdb.getCollectionNames().includes(name);
  if (!exists) {
    mdb.createCollection(name, validator ? { validator, validationLevel: "moderate", validationAction: "error" } : {});
    print(`created ${name}`);
  } else if (validator) {
    mdb.runCommand({ collMod: name, validator, validationLevel: "moderate", validationAction: "error" });
    print(`updated validator ${name}`);
  }
}

// ---------------------------------------------------------------- seed (reference) collections
ensureCollection("banks", { $jsonSchema: {
  bsonType: "object", required: ["_id", "code_type", "bank_name", "country", "synthetic"],
  properties: {
    code_type: { enum: ["IFSC", "BIC8"] },
    country: { bsonType: "string", pattern: "^[A-Z]{2}$" },
    synthetic: { enum: [true] } } } });
mdb.banks.createIndex({ code_type: 1, country: 1 });

ensureCollection("parties", { $jsonSchema: {
  bsonType: "object", required: ["_id", "kind", "name", "address", "account_number", "tags", "synthetic"],
  properties: {
    kind: { enum: ["INDIVIDUAL", "ORGANISATION"] },
    address: { bsonType: "object", required: ["street", "town", "country"] },
    tags: { bsonType: "array" },
    synthetic: { enum: [true] } } } });
mdb.parties.createIndex({ tags: 1 });
mdb.parties.createIndex({ watchlist_ref: 1 }, { sparse: true });

ensureCollection("scenarios", { $jsonSchema: {
  bsonType: "object", required: ["_id", "category", "formats", "enabled", "debtor_party_id", "creditor_party_id", "expected"],
  properties: {
    category: { enum: ["CLEAN", "LEVEL_1_BASE", "LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW", "INVALID"] },
    formats: { bsonType: "array", minItems: 1, items: { enum: ["NEFT", "RTGS", "MT103", "PACS008"] } },
    enabled: { bsonType: "bool" },
    expected: { bsonType: "object", required: ["validation", "final_state", "rule_status"] } } } });
mdb.scenarios.createIndex({ category: 1, enabled: 1, formats: 1 });

ensureCollection("narratives");
mdb.narratives.createIndex({ category: 1, formats: 1 });

ensureCollection("message_formats");

// ---------------------------------------------------------------- runtime collections
ensureCollection("payments", { $jsonSchema: {
  bsonType: "object",
  required: ["_id", "source_system", "txn_ref", "format", "scenario_id", "category", "batch_id", "event", "validation", "created_at", "synthetic"],
  properties: {
    _id: { bsonType: "string", pattern: "^pay_[0-9A-HJKMNP-TV-Z]{26}$" },
    source_system: { bsonType: "string" },
    txn_ref: { bsonType: "string" },
    format: { enum: ["NEFT", "RTGS", "MT103", "PACS008"] },
    category: { enum: ["CLEAN", "LEVEL_1_BASE", "LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW", "INVALID", "CUSTOM"] },
    validation: { bsonType: "object", required: ["status", "issues"] },
    synthetic: { enum: [true] } } } });
mdb.payments.createIndex({ source_system: 1, txn_ref: 1 }, { unique: true, name: "uq_source_txn_ref" });
mdb.payments.createIndex({ batch_id: 1 });
mdb.payments.createIndex({ "status.state": 1, updated_at: -1 });
mdb.payments.createIndex({ scenario_id: 1, created_at: -1 });
mdb.payments.createIndex({ category: 1, format: 1, created_at: -1 });
mdb.payments.createIndex({ "verification.match": 1 }, { sparse: true });
mdb.payments.createIndex({ created_at: 1 }, { expireAfterSeconds: 90 * 24 * 3600, name: "ttl_90d" });

ensureCollection("outbox", { $jsonSchema: {
  bsonType: "object", required: ["_id", "payment_id", "topic", "key", "event", "status", "created_at", "attempts"],
  properties: { status: { enum: ["PENDING", "PUBLISHED", "FAILED"] }, attempts: { bsonType: "int" } } } });
mdb.outbox.createIndex({ status: 1, created_at: 1 });
mdb.outbox.createIndex({ payment_id: 1 });
mdb.outbox.createIndex({ published_at: 1 }, { expireAfterSeconds: 7 * 24 * 3600, name: "ttl_published_7d" });

ensureCollection("batches");
mdb.batches.createIndex({ started_at: -1 });
mdb.batches.createIndex({ request_id: 1 }, { sparse: true });

ensureCollection("generation_requests");
mdb.generation_requests.createIndex({ requested_at: -1 });
mdb.generation_requests.createIndex({ idempotency_key: 1 }, { unique: true, sparse: true });

ensureCollection("processed_events");
mdb.processed_events.createIndex({ consumer: 1, event_id: 1 }, { unique: true, name: "uq_consumer_event" });
mdb.processed_events.createIndex({ processed_at: 1 }, { expireAfterSeconds: 30 * 24 * 3600, name: "ttl_30d" });

ensureCollection("orphan_statuses");
mdb.orphan_statuses.createIndex({ payment_id: 1 });
mdb.orphan_statuses.createIndex({ received_at: 1 }, { expireAfterSeconds: 30 * 24 * 3600 });

ensureCollection("counters");  // _id = "<FORMAT>:<yyyymmdd>", field seq

print(`mockdb setup complete on ${dbName}`);
