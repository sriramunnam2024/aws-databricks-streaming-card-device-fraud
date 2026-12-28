# Databricks notebook source
# MAGIC %md
# MAGIC # Resolve environment parameters
# MAGIC
# MAGIC Job parameters from the DABS target are exposed as notebook widgets.
# MAGIC This task prints the resolved values so dev, int, and prod can be checked
# MAGIC before the streaming job runs.

# COMMAND ----------

PARAM_NAMES = [
    "env",
    "resource_mode",
    "aws_region",
    "aws_account_id",
    "catalog",
    "schema",
    "lake_bucket",
    "payment_path",
    "signal_path",
    "bronze_payment_path",
    "bronze_signal_path",
    "silver_path",
    "gold_path",
    "checkpoint_path",
    "payment_stream_name",
    "signal_stream_name",
]

for name in PARAM_NAMES:
    dbutils.widgets.text(name, "")

resolved = {name: dbutils.widgets.get(name) for name in PARAM_NAMES}

missing = [name for name, value in resolved.items() if not value]
if missing:
    raise ValueError(f"Missing required job parameters: {', '.join(missing)}")

print("Resolved card-device-fraud parameters")
for name in PARAM_NAMES:
    print(f"{name}={resolved[name]}")

dbutils.notebook.exit(resolved["env"])
