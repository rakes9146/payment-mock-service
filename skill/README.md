# payment-mock-service — Claude Code skill

## Install

Copy this folder into your project (or into your user skills folder):

```
<your-project>/.claude/skills/payment-mock-service/      # project-level
~/.claude/skills/payment-mock-service/                    # available in every project
```

Restart Claude Code in VS Code (or start a new session) so it picks up the skill.

## Kick-off prompt

Paste this in Claude Code from an empty project folder:

> Use the payment-mock-service skill to build the Payment Mock Service.
> Follow the build order in the skill one step at a time, run the tests
> after each step, and show me the results before moving on. Copy the
> schemas, samples and Mongo seed files from the skill's assets into the
> project as described.

Useful follow-ups:
- "Add a new LEVEL_3 scenario for a vessel name in MT103 field 70 using the skill's rules."
- "Point the mock at my Lightsail Kafka broker with SASL_SSL."
- "Run the integration tests with the stub orchestrator and show me the report."

## What's inside

| Path | Contents |
|---|---|
| `SKILL.md` | The framed requirements: scope, rules, stack, layout, config, build order, tests, acceptance criteria |
| `references/` | Scenario catalog, message format rules, Kafka contracts, MongoDB design |
| `assets/schemas/` | JSON Schemas (draft 2020-12) for the envelope, `payments.inbound.v1`, `payment.status.v1`, dead-letter |
| `assets/samples/inbound/` | 13 sample `PaymentSubmitted` events covering all 4 formats and all categories |
| `assets/samples/responses/` | 9 sample `PaymentStatusChanged` events and 1 dead-letter event |
| `assets/samples/index.json` | Topic, key, scenario and expected state for every sample |
| `assets/mongo/seed/` | `banks`, `parties`, `scenarios`, `narratives`, `message_formats` (mongoimport-ready) |
| `assets/mongo/mongo-init.js` | Collections, validators and indexes for `mockdb` |

All data is fictional and marked `synthetic: true`. The Level 1/2/3 category
definitions are proposed business rules and still need confirmation.
