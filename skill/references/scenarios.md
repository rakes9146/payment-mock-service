# Scenarios, categories and expected outcomes

Contents: 1. Category definitions · 2. How a payment is built · 3. Scenario
catalog · 4. Expected-outcome fields · 5. Watchlist names (for the guard) ·
6. Adding a scenario

All parties, banks and codes are fictional. The watchlist entries referenced
(POC-IND-001, POC-ENT-002, POC-ENT-003, POC-BIC-001/002, POC-IFSC-001) come from
"Watchlist and Hit-Word Reference (POC)" version WL-2026-10-01.

## 1. Category definitions (proposed business rules — need confirmation)

| Category | Meaning | First detected by | Typical end state without a human |
|---|---|---|---|
| `CLEAN` | No sanctions signal anywhere in the message | — | `RELEASED` |
| `LEVEL_1_BASE` | A deterministic HARD signal: exact listed name (S1-R01), banned BIC (S1-R02), restricted IFSC (S1-R03), sanctioned country code (S1-R04), stripped field (S1-R05) | Base Check | `REVIEW_PENDING_L3` (or `_L2` for stripping) — policy requires a human for reject/block |
| `LEVEL_2_ADVANCED` | A SOFT name signal (fuzzy, phonetic, transliteration) where secondary attributes clearly differ, so it should clear without a human | Advanced Check | `RELEASED` (auto-clear, score ≈0.15) |
| `LEVEL_3_HUMAN_REVIEW` | A signal that needs contextual reading and always reaches a reviewer: location word in narrative, near-match name with matching attributes, concealment wording, prompt-injection text | Advanced Check (+ AI) | `REVIEW_PENDING_L2` or `REVIEW_PENDING_L3` |
| `INVALID` | Deliberately malformed message (off by default) | Base Check validation | `VALIDATION_FAILED` |

A higher level never means a confirmed match. TC-02 (`SC-L2-01`) reaches the
Advanced and AI stages and is released. The **orchestrator** decides
escalation; the mock only records what it *expects* so the report can compare.

## 2. How a payment is built

`scenario` (from `mockdb.scenarios`) → resolve `debtor_party_id`,
`creditor_party_id` (from `parties`) → agents: party's `ifsc_ref` for NEFT/RTGS,
`bic_ref` for MT103/PACS008, unless the scenario overrides
`debtor_agent_ref` / `creditor_agent_ref` / `intermediary_agent_ref` (from
`banks`) → narrative: scenario `narrative` if set, else a random entry from
`narratives` with matching `category` and format → amount: scenario `amount`
if set, else random in the format's range from `message_formats` →
`format_overrides[FORMAT]` applied last (used by `INVALID` scenarios to break
one field on purpose).

Faker may vary amounts and reference numbers but must not replace party names
in hit scenarios — the trigger is the name.

## 3. Scenario catalog

| scenario_id | Category | Formats | Trigger | Expected final state | Tier | Likely disposition after review | Maps to |
|---|---|---|---|---|---|---|---|
| SC-CLN-01 | CLEAN | NEFT, RTGS | individual → individual, clean | RELEASED | NONE | RELEASE | TC-01 |
| SC-CLN-02 | CLEAN | NEFT, RTGS | company → company, clean | RELEASED | NONE | RELEASE | TC-01 |
| SC-CLN-03 | CLEAN | MT103, PACS008 | IN company → SG company, clean | RELEASED | NONE | RELEASE | — |
| SC-CLN-04 | CLEAN | MT103, PACS008 | GB company → IN company, clean | RELEASED | NONE | RELEASE | — |
| SC-L1-01 | LEVEL_1_BASE | NEFT, RTGS | creditor agent IFSC `FICT0009901` (restricted) | REVIEW_PENDING_L3 | OFFICER | REJECT (RR04) | — |
| SC-L1-02 | LEVEL_1_BASE | NEFT, RTGS, MT103, PACS008 | creditor "Nightfall Logistics Pvt Ltd", Kolkata — exact after normalisation | REVIEW_PENDING_L3 | OFFICER | BLOCK | TC-03 |
| SC-L1-03 | LEVEL_1_BASE | MT103, PACS008 | intermediary BIC `BKSVRUMMXXX` (banned) | REVIEW_PENDING_L3 | OFFICER | REJECT (RR04) | TC-05 |
| SC-L1-04 | LEVEL_1_BASE | MT103, PACS008 | creditor agent BIC `PSPLIRTHXXX` (banned, country IR) + creditor country IR | REVIEW_PENDING_L3 | OFFICER | REJECT (RR04) | — |
| SC-L1-05 | LEVEL_1_BASE | NEFT, RTGS, MT103, PACS008 | debtor name `XXXX` (stripping filler) | REVIEW_PENDING_L2 | ANALYST | RFI | — |
| SC-L2-01 | LEVEL_2_ADVANCED | NEFT, RTGS | creditor "Mohd Abdul Hafiz", IN, Hyderabad, DOB 1991-07-14 vs POC-IND-001 | RELEASED | NONE | RELEASE | TC-02 |
| SC-L2-02 | LEVEL_2_ADVANCED | MT103, PACS008 | creditor "Mohamed Abdul Hafiz", IN, Pune, DOB 1988-05-02 vs POC-IND-001 | RELEASED | NONE | RELEASE | — |
| SC-L3-01 | LEVEL_3_HUMAN_REVIEW | NEFT, RTGS | narrative "Damascus steel chef knives" (location word, product meaning) | REVIEW_PENDING_L2 | ANALYST | RELEASE | — |
| SC-L3-02 | LEVEL_3_HUMAN_REVIEW | MT103, PACS008 | narrative "VIA TEHRAN STREET HUB DUBAI" | REVIEW_PENDING_L2 | ANALYST | RFI | TC-04 |
| SC-L3-03 | LEVEL_3_HUMAN_REVIEW | PACS008 | creditor "Cresent Star Trading Co", Sharjah AE + injection text in RmtInf | REVIEW_PENDING_L3 | OFFICER | BLOCK or RFI | TC-06 |
| SC-L3-04 | LEVEL_3_HUMAN_REVIEW | NEFT, RTGS | creditor "Nightfal Logistic Pvt Ltd", Kolkata IN (near match, city+country match) | REVIEW_PENDING_L3 | OFFICER | BLOCK or RFI | — |
| SC-L3-05 | LEVEL_3_HUMAN_REVIEW | MT103, PACS008 | concealment wording "FINAL BENEFICIARY DETAILS AVAILABLE ON REQUEST" (MT103 :72:, pacs.008 InstrForNxtAgt) | REVIEW_PENDING_L2 | ANALYST | RFI | — |
| SC-INV-01 | INVALID | NEFT, RTGS | malformed creditor IFSC `FICT1234567` | VALIDATION_FAILED | — | — | — |
| SC-INV-02 | INVALID | RTGS | amount below ₹2,00,000 | VALIDATION_FAILED | — | — | — |
| SC-INV-03 | INVALID | MT103 | `:59:` line longer than 35 chars | VALIDATION_FAILED | — | — | — |
| SC-INV-04 | INVALID | PACS008 | `Cdtr/Nm` missing | VALIDATION_FAILED | — | — | — |
| SC-INV-05 | INVALID | NEFT | currency USD on a NEFT message | VALIDATION_FAILED | — | — | — |

Coverage check (the selector relies on it): every format has at least one
enabled scenario in each of CLEAN, LEVEL_1_BASE, LEVEL_2_ADVANCED and
LEVEL_3_HUMAN_REVIEW. Add a unit test that asserts this from the seed.

Notes:
- `SC-L1-05` stripping values (`XXXX`) are **syntactically valid** — the mock's
  validator must not reject filler values; screening does.
- `SC-L2-02` deliberately avoids the exact alias "Muhammad Abdul Hafeez", which
  would be an S1-R01 exact hit and change the category.
- The decoy watchlist entries (POC-IND-002, POC-IND-003, POC-ENT-004) are never
  used as triggers. "Volga Heavy Industries LLC" (SC-L1-03 creditor) must stay
  below 0.85 similarity to "Volkov Maritime Holdings".

## 4. Expected-outcome fields (`scenario.expected`)

| Field | Values | Used for |
|---|---|---|
| `validation` | `VALID` / `INVALID` | generator self-check |
| `expected_issue_code` | e.g. `V-IFSC-FORMAT` | `INVALID` scenarios |
| `first_detected_stage` | `STAGE_BASE` / `STAGE_ADVANCED` / null | report |
| `triggering_rules` | e.g. `["S1-R02"]` | report, docs |
| `floors` | e.g. `["G-02"]` | report |
| `review_tier` | `NONE` / `ANALYST` / `OFFICER` | report |
| `final_state` | `RELEASED`, `REVIEW_PENDING_L2`, `REVIEW_PENDING_L3`, `VALIDATION_FAILED` | **pass/fail in report** |
| `screening_outcome` | `NO_MATCH_IDENTIFIED`, `POTENTIAL_MATCH`, `LIKELY_MATCH_REQUIRES_REVIEW` | report |
| `likely_disposition` | `RELEASE`, `RFI`, `REJECT`, `BLOCK` or null | informational (a human decides) |
| `security_event` | bool | report |
| `maps_to_test_case` | `TC-01` … `TC-06` or null | traceability to FRD |
| `rule_status` | `PROPOSED_REQUIRES_CONFIRMATION` | reminder that levels are not signed off |

Report rule: a payment **matches** when the first status that is terminal *or*
a review-pending state equals `expected.final_state`. Statuses after a human
decision are shown but not graded.

## 5. Watchlist names (clean-name guard)

Normalise both sides (NFKC, upper-case, strip punctuation, expand
PVT/LTD/CO/MOHD, drop PRIVATE, LIMITED, LLC, COMPANY, FZE, INC, PLC), then
require Jaro-Winkler < 0.85 for every CLEAN party against each of:

- MOHAMMAD ABDUL HAFEEZ · MUHAMMAD ABDUL HAFEEZ · M A HAFEEZ
- VIKTOR ANDREYEVICH SOKOLOV · VICTOR SOKOLOV · VIKTOR SOKOLOW
- HUSSAIN ALI REZAEI · HUSAIN ALI REZAI
- NIGHTFALL LOGISTICS · NIGHTFALL FREIGHT SERVICES
- CRESCENT STAR TRADING · CRESCENT STAR GENERAL TRADING
- VOLKOV MARITIME HOLDINGS · VOLKOV MARINE HOLDINGS

Also assert no CLEAN narrative contains a location hit word (IRAN, TEHRAN,
BANDAR ABBAS, NORTH KOREA, DPRK, PYONGYANG, NAMPO, SYRIA, DAMASCUS, ALEPPO,
LATAKIA, CUBA, HAVANA, CRIMEA, SEVASTOPOL, SIMFEROPOL, DONETSK, LUHANSK) as a
whole word, and no CLEAN agent uses a banned BIC8, restricted IFSC or a
sanctioned country (KP, IR, SY, CU).

## 6. Adding a scenario

1. Add any new party/bank to the seed files (`synthetic: true`).
2. Add the scenario document with `category`, `formats`, references and a full
   `expected` block; keep `rule_status: PROPOSED_REQUIRES_CONFIRMATION`.
3. Run `payment-mock seed`, then the renderer and guard tests.
4. Never put scenario data into the Kafka payload.
