# Databricks notebook source
# MAGIC %md
# MAGIC # Score gold rows with the trained fraud model
# MAGIC
# MAGIC This is downstream of the rule score. Each payment keeps `fraud_rule_hit`
# MAGIC and also receives `fraud_ml_probability` and `fraud_ml_hit`.

# COMMAND ----------

# MAGIC %run ./ml_features

# COMMAND ----------

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

PARAM_DEFAULTS = {
    "env": "dev",
    "resource_mode": "real",
    "catalog": "fraud_dev",
    "schema": "card_device",
    "silver_path": "s3://card-device-fraud-dev-example/dev/silver/delta/payment_device",
    "gold_path": "s3://card-device-fraud-dev-example/dev/gold/delta/fraud_scored",
    "model_path": "/Volumes/fraud_dev/card_device/fraud_models/fraud_ml",
    "ml_score_path": "s3://card-device-fraud-dev-example/dev/gold/delta/fraud_ml_scored",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

env = dbutils.widgets.get("env")
resource_mode = dbutils.widgets.get("resource_mode")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
silver_path = dbutils.widgets.get("silver_path")
gold_path = dbutils.widgets.get("gold_path")
model_path = dbutils.widgets.get("model_path")
ml_score_path = dbutils.widgets.get("ml_score_path")

if resource_mode == "dummy":
    dbutils.notebook.exit(f"{env} is configured with dummy resources. ML scoring skipped.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

raw, source = load_scoring_frame(spark, catalog, schema, silver_path, gold_path)
prepared = prepare_features(raw)
model = PipelineModel.load(model_path)
scored = model.transform(prepared)

gold_table = f"{catalog}.{schema}.gold_fraud_scored"
if spark.catalog.tableExists(gold_table):
    rules = spark.table(gold_table).select("payment_id", "fraud_rule_hit")
elif "fraud_rule_hit" in prepared.columns:
    rules = prepared.select("payment_id", "fraud_rule_hit")
else:
    rules = prepared.select("payment_id").withColumn("fraud_rule_hit", F.lit(None).cast("boolean"))

ml_scored = (
    scored.join(rules, "payment_id", "left")
    .withColumn("fraud_ml_probability", vector_to_array("probability")[1])
    .withColumn("fraud_ml_hit", F.col("prediction") == 1)
    .select(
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
        "fraud_ml_probability",
        "fraud_ml_hit",
        "is_fraud_label",
    )
)

ml_scored.write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.gold_fraud_ml_scored")
try:
    ml_scored.write.mode("overwrite").format("delta").save(ml_score_path)
except Exception as exc:
    print("s3 ml score write skipped", exc)

print("source", source)
print("ml_scored", ml_scored.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare the model score with the rule and the label
# MAGIC
# MAGIC The rule remains the contract decision. The model score is an additional
# MAGIC downstream signal.

# COMMAND ----------

display(
    ml_scored.agg(
        F.count("*").alias("scored_rows"),
        F.sum(F.col("fraud_rule_hit").cast("int")).alias("rule_hits"),
        F.sum(F.col("fraud_ml_hit").cast("int")).alias("ml_hits"),
        F.sum(F.col("is_fraud_label").cast("int")).alias("fraud_labels"),
        F.sum(((F.col("fraud_ml_hit") == True) & (F.col("is_fraud_label") == True)).cast("int")).alias("ml_tp"),
        F.sum(((F.col("fraud_ml_hit") == True) & (F.col("is_fraud_label") == False)).cast("int")).alias("ml_fp"),
        F.sum(((F.col("fraud_ml_hit") == False) & (F.col("is_fraud_label") == True)).cast("int")).alias("ml_fn"),
        F.sum(((F.col("fraud_rule_hit") == True) & (F.col("fraud_ml_hit") == False)).cast("int")).alias(
            "rule_only"
        ),
        F.sum(((F.col("fraud_rule_hit") == False) & (F.col("fraud_ml_hit") == True)).cast("int")).alias(
            "ml_only"
        ),
    )
)

display(
    ml_scored.filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600")).orderBy(
        "payment_id"
    )
)
