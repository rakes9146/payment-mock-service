# Message formats: structure, ID rules and validation

Contents: 1. Common rules · 2. NEFT · 3. RTGS · 4. SWIFT MT103 ·
5. ISO 20022 pacs.008 · 6. Validation issue codes

Every format below is a **simplified POC message**. It borrows real field names
so parsers in other services look realistic, but it is not production-valid.
Payloads always carry `simplified: true` and `synthetic: true`. Reference
outputs: `assets/samples/inbound/*.json`.

## 1. Common rules

- Amounts are **decimal strings** with exactly 2 decimals (`"25000.00"`), never
  floats. Use `decimal.Decimal` internally.
- Dates are the generation date in Asia/Kolkata; event timestamps are UTC.
- Account numbers are synthetic 12-digit strings from the parties seed. The mock
  sends them unmasked (it is the source system); masking happens downstream.
- Agents: NEFT/RTGS use the party's `ifsc_ref`; MT103/pacs.008 use `bic_ref`,
  unless the scenario overrides an agent.
- The renderer must not "fix" scenario triggers (`XXXX`, near-match spellings,
  injection text). Validators check syntax, not sanctions content.

### Transaction reference (`txn_ref`) per format

| Format | Pattern | Example | Note |
|---|---|---|---|
| NEFT | `{bank4}N{yy}{julian ddd}{6-digit seq}` = 16 chars | `FICTN26290000001` | modelled on NEFT UTR |
| RTGS | `{bank4}R5{yyyymmdd}{8-digit seq}` = 22 chars | `ZZBKR52026101700000004` | modelled on RTGS UTR |
| MT103 | `MT{yymmdd}{8-digit seq}` = 16 chars | `MT26101700000007` | goes in `:20:` (max 16) |
| PACS008 | `TX{yyyymmdd}{8-digit seq}` = 18 chars | `TX2026101700000010` | goes in `PmtId/TxId` |

`bank4` = first 4 characters of the debtor agent IFSC. The sequence comes from
a MongoDB counter (`counters` document per format per day, incremented with
`find_one_and_update(..., upsert=True)`), so restarts never reuse a reference.
Combined with the unique index on `{source_system, txn_ref}` this makes
duplicates impossible.

Other IDs: `payment_id = "pay_" + ULID`; `batch_id = "bat_" + ULID`;
`event_id` = UUIDv7; pacs.008 `UETR` and MT103 block-3 `{121:}` = UUIDv4;
pacs.008 `MsgId = {debtor BIC8}{yyyymmdd}{6-digit seq}`.

## 2. NEFT (`format: NEFT`, `content_type: application/json`)

Modelled on the SFMS NEFT N06 customer credit fields.

```json
{
  "message_type": "N06",
  "utr": "FICTN26290000001",
  "transaction_date": "2026-10-17",
  "amount": "25000.00",
  "currency": "INR",
  "sender":      {"ifsc": "FICT0001001", "account_type": "10", "account_number": "900000001001", "name": "Ravi Kumar", "address": "14 Hill Road, Bandra West, Mumbai, Maharashtra 400050, IN"},
  "beneficiary": {"ifsc": "ZZBK0000101", "account_type": "10", "account_number": "900000001002", "name": "Ananya Deshpande", "address": "7 Prabhat Road, Pune, Maharashtra 411004, IN"},
  "remittance_info": "Invoice INV-2207 consulting fees"
}
```

Validation: `utr` 16 chars; IFSC `^[A-Z]{4}0[A-Z0-9]{6}$` on both sides;
`currency == "INR"`; amount > 0; names 1–50 chars; account 9–18 digits;
`remittance_info` ≤ 140 chars; all required keys present.

## 3. RTGS (`format: RTGS`, `content_type: application/json`)

Same structure as NEFT with these differences:
`message_type: "R41"`, `value_date` instead of `transaction_date`,
`sender_to_receiver_info` instead of `remittance_info`, `utr` 22 chars,
**amount ≥ 200000.00 INR**. `sender_to_receiver_info` is mandatory (FRD POC
rule: large-value payments state a purpose).

## 4. SWIFT MT103 (`format: MT103`, `content_type: text/x-swift-mt`)

String with blocks 1–4 and CRLF (`\r\n`) inside block 4. Swift retired MT103
for cross-border instructions in November 2025, so treat this as a
legacy/contingency demo format.

```
{1:F01FICTINBBAXXX0000000000}{2:I103ZZSGSGSGXXXXN}{3:{121:<uuid4>}}{4:
:20:MT26101700000009
:23B:CRED
:32A:261017USD27300,00
:50K:/900000002004
APEX PETROCHEMICALS LTD
NARIMAN BHAVAN, NARIMAN POINT
MUMBAI 400021
IN
:52A:FICTINBBXXX
:56A:<intermediary BIC11, only if present>
:57A:ZZSGSGSGXXX
:59:/800000003001
MARINA BAY COMPONENTS PTE LTD
8 MARINA VIEW
SINGAPORE 018960
SG
:70:PAYMENT FOR VALVES AND FITTINGS
ORDER 6402
:71A:SHA
:72:/BNF/FINAL BENEFICIARY DETAILS
//AVAILABLE ON REQUEST
-}
```

Building rules:
- Block 1 = `F01` + debtor-agent BIC8 + `A` + branch (3) + `0000000000`.
- Block 2 = `I103` + next bank (intermediary if present, else creditor agent)
  BIC8 + `X` + branch + `N`.
- Text upper-cased; wrap words at 35 characters; `:72:` first line starts with
  `/BNF/` and continuation lines with `//`.

Validation (`V-MT-*` codes):
- Header regex: `^\{1:F01[A-Z0-9]{12}\d{10}\}\{2:I103[A-Z0-9]{12}N\}\{3:\{121:<uuid4>\}\}\{4:\r\n`.
- Mandatory tags: `:20:`, `:23B:`, `:32A:`, `:50K:`, `:57A:`, `:59:`, `:71A:`;
  block ends with `\r\n-}`.
- `:20:` ≤ 16 chars, no leading/trailing `/`, no `//`.
- `:32A:` = `YYMMDD` + 3-letter currency + amount with comma decimal
  (`^\d{6}[A-Z]{3}\d{1,12},\d{0,2}$`).
- Every line ≤ 35 characters and only Swift x-charset
  `A-Z a-z 0-9 / - ? : ( ) . , ' +` and space.
- `:50K:`/`:59:` ≤ 4 lines after the account line; `:70:` ≤ 4 lines;
  `:72:` ≤ 6 lines.
- BICs in `:52A:`, `:56A:`, `:57A:` match
  `^[A-Z]{4}[A-Z]{2}[A-Z0-9]{2}([A-Z0-9]{3})?$`.

## 5. ISO 20022 pacs.008 (`format: PACS008`, `content_type: application/xml`)

`pacs.008.001.08`, one transaction, namespace
`urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08`. Elements must follow XSD
order: in `CdtTrfTxInf` the order used is `PmtId, IntrBkSttlmAmt,
IntrBkSttlmDt, ChrgBr, InstgAgt, InstdAgt, IntrmyAgt1?, Dbtr, DbtrAcct,
DbtrAgt, CdtrAgt, Cdtr, CdtrAcct, InstrForNxtAgt?, RmtInf`. In `PstlAdr` the
order is `StrtNm, PstCd, TwnNm, Ctry`.

Key mappings:
- `PmtId`: `InstrId`, `EndToEndId`, `TxId` (= `txn_ref`), `UETR`.
- `InstdAgt` = intermediary if present, else creditor agent.
- `IntrmyAgt1` = scenario `intermediary_agent_ref` (SC-L1-03 uses banned
  `BKSVRUMMXXX`).
- Individuals with DOB get
  `Cdtr/Id/PrvtId/DtAndPlcOfBirth{BirthDt, CityOfBirth, CtryOfBirth}` (used by
  SC-L2-02 so attribute comparison has data).
- `InstrForNxtAgt/InstrInf` carries scenario `instruction_for_next_agent`.
- `RmtInf/Ustrd` carries the narrative (≤ 140 chars).

Build the XML with `lxml.etree` (never string concatenation in the real code)
and serialise with an XML declaration and UTF-8.

Validation (`V-PACS008-*` codes): well-formed; root namespace as above;
required elements `GrpHdr/MsgId`, `GrpHdr/CreDtTm`, `GrpHdr/NbOfTxs = 1`,
`GrpHdr/SttlmInf/SttlmMtd`, `PmtId/EndToEndId`, `PmtId/UETR` (UUIDv4),
`IntrBkSttlmAmt/@Ccy`, `ChrgBr` in `DEBT|CRED|SHAR|SLEV`, `Dbtr/Nm`,
`DbtrAgt`, `CdtrAgt`, `Cdtr/Nm`; `Nm` ≤ 140 chars; `Ustrd` ≤ 140 chars;
BICFI regex as MT103. Optional: if `schemas/xsd/pacs.008.001.08.xsd` is
present (the official XSD is free to download from iso20022.org), validate
against it with `lxml.etree.XMLSchema`; otherwise skip that test with a reason.

## 6. Validation issue codes

| Code | Meaning |
|---|---|
| `V-REQUIRED` | missing required field (domestic) |
| `V-IFSC-FORMAT` | IFSC not `^[A-Z]{4}0[A-Z0-9]{6}$` |
| `V-BIC-FORMAT` | BIC not 8/11 valid characters |
| `V-CURRENCY` | currency not allowed for the format |
| `V-AMOUNT` | amount not a positive 2-decimal string |
| `V-RTGS-MIN-AMOUNT` | RTGS amount below 200000.00 |
| `V-TEXT-LENGTH` | free text over its limit |
| `V-UTR-FORMAT` | `txn_ref` does not match the format pattern |
| `V-MT-HEADER` | MT103 block 1/2/3 malformed |
| `V-MT-TAG-MISSING` | mandatory MT103 tag missing |
| `V-MT-LINE-LENGTH` | line over 35 characters |
| `V-MT-CHARSET` | character outside Swift x-charset |
| `V-MT-32A` | `:32A:` malformed |
| `V-PACS008-XML` | not well-formed / wrong namespace |
| `V-PACS008-REQUIRED` | required element missing |
| `V-PACS008-XSD` | XSD validation failed (only when XSD present) |

Each issue is `ValidationIssue(code, field, message)`. Store the list on the
payment document (`validation.issues`).
