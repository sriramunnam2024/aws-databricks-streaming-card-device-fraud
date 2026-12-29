# AWS Databricks streaming: card and device fraud

Synthetic UK retail-bank portfolio. Seed 42. Not a real bank.

This project is the streaming fraud use case only. Source files were copied from `banking-data-platform`.

## Source files

- `data/topics/payment_authorized.jsonl` — 25,080 payment authorization events
- `data/nosql/device_signal.jsonl` — 25,080 device signals, joined on `payment_id`
- `data/nosql/app_session.jsonl` — optional session context
- `data/expected/injected_defects.csv` — includes 50 late device signals

The frozen source contract is in `docs/data_contract.md`.

## Current flow

1. DE inspects the source files and freezes the data contract
2. Terraform creates `dev` lake infra; DABS defines `dev`, `int`, and `prod`
3. Replay payments and device signals as ordered files
4. Terraform creates one `m7i-flex.large` EC2 host for PostgreSQL, Kafka, and Debezium
5. Load the synthetic rows into PostgreSQL on that host
6. Debezium publishes PostgreSQL changes to Kafka
7. Databricks bronze reads the Kafka topics and writes raw events to S3
8. Parse Debezium JSON into payment and device tables
9. Lakeflow pipeline streams Kafka to bronze, silver, and gold tables
10. Silver join on `payment_id`, keep late signals and blank merchant country
11. Gold rule score from joined fields
12. Evaluate `fraud_rule_hit` against `is_fraud_label`
13. Train a downstream ML model on the joined fields
14. Score gold rows with `fraud_ml_probability` and compare with the rule

Amazon MSK, Kinesis, and Aurora are blocked on the current free AWS account plan. The `dev` database and stream bus run together on one EC2 host.

## Secrets and examples

Keep tokens, account IDs, workspace URLs, Kafka host addresses, `.env`, `.databrickscfg`, `databricks.yml`, `*.tfvars`, Terraform state, and local override files out of git. Use the committed `*.example` files as the generic templates.

Copy these before a local deploy:

- `databricks.yml.example` -> `databricks.yml`
- `.env.example` -> `.env`
- `infra/terraform/env/dev.tfvars.example` -> `infra/terraform/env/dev.tfvars`
- `infra/env/dev.yml.example` -> `infra/env/dev.local.yml`

## Environments

| Target | Workspace and lake | Job and pipeline parameters |
|---|---|---|
| `dev` | Real, created during the infra step | Real Kafka, catalog, and S3 paths |
| `int` | Dummy | Dummy Kafka, catalog, and S3 paths |
| `prod` | Dummy | Dummy Kafka, catalog, and S3 paths |

DABS passes those values into the streaming job and the Lakeflow pipeline. Dummy targets set `resource_mode=dummy`, so the notebooks exit without reading Kafka.

## Job

Databricks Structured Streaming reads both streams, joins on `payment_id`, keeps late device signals, and scores each payment. `is_fraud_label` is the evaluation label. The decision comes from the joined fields.

The ML job is downstream of gold. It trains on `is_fraud_label`, writes a model under the environment `model_path`, and scores each payment with `fraud_ml_probability`. The rule score stays the contract decision.
