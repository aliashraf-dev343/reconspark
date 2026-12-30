# Data model

The contracts are defined in `src/reconspark/transformations/schemas.py`. All data is synthetic.

## Conventions

- Money is stored as integer cents in 64-bit integer columns with the suffix `_cents`.
- Timestamps are UTC and use the suffix `_ts`.
- USD is the only supported currency.
- Each source has a **typed** schema for validated data and a **raw** schema that reads the same
  columns as text. Raw text keeps values that cannot be converted, so they can be quarantined
  with their original content.
- Spark does not enforce `nullable=False` when it reads files. Required columns are part of the
  contract and must be checked explicitly during validation.

## Orders

Grain: one record per order. Orders are immutable, and `order_id` is the stable event identifier.

| Column | Type | Required | Description |
|---|---|---|---|
| `order_id` | string | yes | Unique order identifier |
| `customer_id` | string | yes | Customer identifier |
| `order_ts` | timestamp | yes | Order creation time |
| `expected_amount_cents` | long | yes | Amount the customer is expected to pay |
| `currency` | string | yes | Transaction currency |

## Payments

Grain: one payment event. A capture and each of its refunds are separate events.

| Column | Type | Required | Description |
|---|---|---|---|
| `event_id` | string | yes | Source event identifier, used to detect repeated delivery |
| `payment_id` | string | yes | Unique identifier of the capture or refund |
| `order_id` | string | yes | Associated order |
| `provider` | string | yes | Payment provider |
| `event_type` | string | yes | `capture` or `refund` |
| `amount_cents` | long | yes | Nonnegative amount, including for refunds |
| `fee_cents` | long | yes | Nonnegative processing fee |
| `event_ts` | timestamp | yes | Payment event time |
| `original_payment_id` | string | refunds only | Capture that the refund returns |
| `currency` | string | yes | Transaction currency |

## Settlements

Grain: one settlement allocation. A payment can have several allocations.

| Column | Type | Required | Description |
|---|---|---|---|
| `event_id` | string | yes | Source event identifier |
| `settlement_id` | string | yes | Settlement identifier |
| `payment_id` | string | yes | Associated capture or refund |
| `settled_amount_cents` | long | yes | Signed amount; negative for refunds |
| `settlement_ts` | timestamp | yes | Settlement time |
| `currency` | string | yes | Transaction currency |

## Provider rules

Grain: one record per provider, maintained in `configs/reconciliation_rules.yaml`.

| Column | Type | Description |
|---|---|---|
| `provider` | string | Payment provider |
| `settlement_sla_hours` | integer | Hours allowed between a payment event and its settlement |

## Bronze records

A Bronze record holds the source columns as text, `_corrupt_record` and the ingestion metadata.
`_corrupt_record` contains the complete source line when the line does not have the expected number
of columns; otherwise it is empty. Empty source fields are stored as null.

## Silver records

Each Silver run contains these datasets:

| Dataset | Grain | Contents |
|---|---|---|
| `orders`, `payments`, `settlements` | One valid record per event | Typed source columns and ingestion metadata |
| `duplicates/<dataset>` | One removed copy | Original values as JSON and ingestion metadata |
| `quarantine/<dataset>` | One rejected record | As for duplicates, and `reason_codes` |

`order_id` is unique in orders, `payment_id` in payments and `event_id` in settlements.

## Gold datasets

The contracts are defined in `src/reconspark/reconciliation/schemas.py`. Every record carries
`run_id`, `as_of_ts` and `rule_version`. Reconciliation results and orphans also carry the source
batch and file, and the identifiers of the records they were compared with.

| Dataset | Grain | Contents |
|---|---|---|
| `order_reconciliation` | One order | Expected, captured and refunded amount, variance, deadline, status |
| `settlement_reconciliation` | One capture or refund | Expected and actual settlement, variance, deadline, status |
| `orphan_payments` | One payment event | Payments whose order is unknown |
| `orphan_settlements` | One settlement allocation | Settlements whose payment is unknown |
| `daily_metrics` | One UTC date | Counts, amounts, exposure and reconciliation rates |
| `provider_metrics` | One provider | Counts, amounts, exposure and reconciliation rate |
| `status_metrics` | One reconciliation, date, provider and status | Counts, amounts and exposure for filtered views; the provider of orders is null |

## Run descriptions

Each complete Silver and Gold run contains `SNAPSHOT.json`. `CURRENT.json` in the layer directory is
a copy of the description of the published run. A run without `SNAPSHOT.json` is incomplete.

| Field | Description |
|---|---|
| `run_id`, `created_at` | Identifier and completion time of the run |
| `rule_version`, `rules_fingerprint` | Configured version and hash of the reconciliation rules |
| `batch_ids` | Bronze batches that the run is based on |
| `counts` | Records by dataset and outcome or status |
| `as_of` | As-of time; Gold only |
| `source_run_id` | Silver run that a Gold run is based on |

## Ingestion metadata

These columns follow the source columns of every ingested record.

| Column | Type | Description |
|---|---|---|
| `ingestion_ts` | timestamp | When the record entered the platform |
| `batch_id` | string | Ingestion batch |
| `source_file` | string | File that contained the record |
