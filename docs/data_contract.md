# Data contract: card and device fraud

Synthetic UK retail-bank portfolio. Seed 42. Not a real bank.

Source files were copied from `banking-data-platform`. This contract is frozen from the step 1 inspection of those files.

## Sources

| File | Rows | Stream order | Role |
|---|---:|---|---|
| `data/topics/payment_authorized.jsonl` | 25,080 | `event_time` | Main payment stream |
| `data/nosql/device_signal.jsonl` | 25,080 | `ingest_time` | Device support stream |
| `data/nosql/app_session.jsonl` | optional | not used in the core job | Session context only |
| `data/expected/injected_defects.csv` | quality list | not a stream | Expected defects |

## Payment columns

`event_name`, `event_time`, `payment_id`, `party_id`, `debit_account_id`, `amount_gbp`, `payment_type`, `channel`, `device_id`, `merchant_country`, `is_fraud_label`

## Device signal columns

`signal_id`, `payment_id`, `party_id`, `device_id`, `event_time`, `ingest_time`, `ip_country`, `device_os`, `app_version`, `session_id`, `geo_country`, `vpn_flag`, `emulator_flag`, `failed_login_count_1h`, `channel`, `source_system`

## Join

- Join key: `payment_id`
- Relationship: one payment to one device signal
- Payment unique `payment_id`: 25,080
- Signal unique `payment_id`: 25,080
- Payments missing a signal: 0
- Signals missing a payment: 0
- Expected join count: 25,080

## Quality cases the job must keep

### Late device signals

- Count: 50
- Rule: `late_signal` is true when the device `ingest_time` date is after the payment `event_time` date
- The defects CSV lists these as `LATE_ARRIVING_EVENT`
- The timestamps that prove lateness come from the payment and device JSON rows

Example: `PAY00000500` / `SIG00000500`

- payment `event_time`: `2025-10-01 15:19:00`
- signal `event_time`: `2025-10-01 15:19:00`
- signal `ingest_time`: `2025-10-02 09:19:00`
- `late_signal`: true

### Blank merchant country

- Count: 35
- Rule: keep the payment; treat blank `merchant_country` as missing
- The defects CSV lists these as `NULL_MERCHANT_COUNTRY`

Example: `PAY00000700`

- `merchant_country`: blank
- `payment_type`: `TRANSFER`

## Scoring

- `is_fraud_label` is the evaluation label only
- The decision must come from joined payment and device fields
- Labeled fraud count: 56

Example labeled fraud: `PAY00001080`

- `payment_type`: `CARD_PURCHASE`
- `merchant_country`: `US`
- `ip_country`: `US`
- `vpn_flag`: true
- `failed_login_count_1h`: 3

One labeled fraud, `PAY00012600`, has a blank `merchant_country`. The job must keep that row.

## Required scored columns

`payment_id`, `event_time`, `ingest_time`, `amount_gbp`, `payment_type`, `merchant_country`, `ip_country`, `vpn_flag`, `failed_login_count_1h`, `late_signal`, `fraud_rule_hit`

## Out of scope for this job

Ledger defects in `injected_defects.csv`, mobile-click analytics, Snowflake, Airflow, Glue, Power BI, and SageMaker.
