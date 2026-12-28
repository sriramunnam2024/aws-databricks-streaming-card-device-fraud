# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: rule score from joined fields
# MAGIC
# MAGIC `is_fraud_label` is kept only for later evaluation. The decision uses payment and device fields.

# COMMAND ----------

# MAGIC %run ./cdc_parse

# COMMAND ----------

PARAM_DEFAULTS = {
    "env": "dev",
    "resource_mode": "real",
    "silver_path": "s3://card-device-fraud-dev-example/dev/silver/delta/payment_device",
    "gold_path": "s3://card-device-fraud-dev-example/dev/gold/delta/fraud_scored",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

env = dbutils.widgets.get("env")
resource_mode = dbutils.widgets.get("resource_mode")
silver_path = dbutils.widgets.get("silver_path")
gold_path = dbutils.widgets.get("gold_path")

if resource_mode == "dummy":
    dbutils.notebook.exit(f"{env} is configured with dummy resources. Gold job skipped.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

silver = spark.read.format("delta").load(silver_path)
gold = score_fraud(silver).select(
    "payment_id",
    "event_time",
    "ingest_time",
    "amount_gbp",
    "payment_type",
    "merchant_country",
    "ip_country",
    "vpn_flag",
    "failed_login_count_1h",
    "late_signal",
    "fraud_rule_hit",
    "is_fraud_label",
    "signal_id",
    "null_merchant_country",
)

gold.write.mode("overwrite").format("delta").save(gold_path)

print("gold", gold.count())
print("fraud_rule_hit", gold.filter(F.col("fraud_rule_hit") == True).count())
print("fraud_label", gold.filter(F.col("is_fraud_label") == True).count())

display(gold.filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600")).orderBy("payment_id"))
