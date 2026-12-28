# Infra and environment contract

Terraform creates the AWS lake and streaming resources. DABS consumes the resulting names.

| Target | Terraform | Resources |
|---|---|---|
| `dev` | `create_resources = true` | S3 now; one EC2 host for PostgreSQL, Kafka, and Debezium next |

MSK, Kinesis, and Aurora are blocked on the free AWS account plan. The updated `dev` path runs PostgreSQL, Kafka, and Debezium on one `m7i-flex.large` host. Terraform still describes the earlier Aurora and `t3.medium` design until it is rewritten.
| `int` | `create_resources = false` | Dummy names only |
| `prod` | `create_resources = false` | Dummy names only |

Debezium runs on MSK Connect. Leave `enable_msk_connect = false` until the plugin zip is uploaded to the lake bucket.

Committed files use generic example values. Copy the examples to gitignored local files before apply:

- `databricks.yml`
- `infra/terraform/env/dev.tfvars`
- `.env`
- `infra/env/dev.local.yml`

Do not commit tokens, account IDs, workspace URLs, `.databrickscfg`, `*.tfvars`, Terraform state, or the Aurora password. The password is stored in Secrets Manager.
