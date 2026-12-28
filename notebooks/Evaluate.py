# Databricks notebook source
# MAGIC %md
# MAGIC # Evaluate gold scores against `is_fraud_label`

# COMMAND ----------

from pyspark.sql import functions as F

PARAM_DEFAULTS = {
    "env": "dev",
    "resource_mode": "real",
    "gold_path": "s3://card-device-fraud-dev-example/dev/gold/delta/fraud_scored",
    "catalog": "fraud_dev",
    "schema": "card_device",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

env = dbutils.widgets.get("env")
resource_mode = dbutils.widgets.get("resource_mode")
gold_path = dbutils.widgets.get("gold_path")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

if resource_mode == "dummy":
    dbutils.notebook.exit(f"{env} is configured with dummy resources. Evaluation skipped.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

pipeline_table = f"{catalog}.{schema}.gold_fraud_scored"
if spark.catalog.tableExists(pipeline_table):
    gold = spark.table(pipeline_table)
    source = pipeline_table
else:
    gold = spark.read.format("delta").load(gold_path)
    source = gold_path

print("source", source)

display(
    gold.agg(
        F.count("*").alias("scored_rows"),
        F.sum(F.col("late_signal").cast("int")).alias("late_signals"),
        F.sum(F.col("null_merchant_country").cast("int")).alias("null_merchant_country"),
        F.sum(F.col("fraud_rule_hit").cast("int")).alias("fraud_rule_hits"),
        F.sum(F.col("is_fraud_label").cast("int")).alias("fraud_labels"),
        F.sum(((F.col("fraud_rule_hit") == True) & (F.col("is_fraud_label") == True)).cast("int")).alias(
            "true_positive"
        ),
        F.sum(((F.col("fraud_rule_hit") == True) & (F.col("is_fraud_label") == False)).cast("int")).alias(
            "false_positive"
        ),
        F.sum(((F.col("fraud_rule_hit") == False) & (F.col("is_fraud_label") == True)).cast("int")).alias(
            "false_negative"
        ),
    )
)

display(gold.filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600")).orderBy("payment_id"))
