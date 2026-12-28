# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: join payments to device signals
# MAGIC
# MAGIC Joins on `payment_id`, keeps late device signals, and keeps blank merchant country.

# COMMAND ----------

# MAGIC %run ./cdc_parse

# COMMAND ----------

PARAM_DEFAULTS = {
    "env": "dev",
    "resource_mode": "real",
    "bronze_payment_path": "s3://card-device-fraud-dev-example/dev/bronze/delta/payment_authorized",
    "bronze_signal_path": "s3://card-device-fraud-dev-example/dev/bronze/delta/device_signal",
    "silver_path": "s3://card-device-fraud-dev-example/dev/silver/delta/payment_device",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

env = dbutils.widgets.get("env")
resource_mode = dbutils.widgets.get("resource_mode")
bronze_payment_path = dbutils.widgets.get("bronze_payment_path")
bronze_signal_path = dbutils.widgets.get("bronze_signal_path")
silver_path = dbutils.widgets.get("silver_path")

if resource_mode == "dummy":
    dbutils.notebook.exit(f"{env} is configured with dummy resources. Silver job skipped.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

payments = spark.read.format("delta").load(bronze_payment_path)
signals = spark.read.format("delta").load(bronze_signal_path)

silver = (
    payments.alias("p")
    .join(signals.alias("s"), F.col("p.payment_id") == F.col("s.payment_id"), "inner")
    .select(
        F.col("p.payment_id").alias("payment_id"),
        F.col("p.event_time").alias("event_time"),
        F.col("s.ingest_time").alias("ingest_time"),
        F.col("p.amount_gbp").alias("amount_gbp"),
        F.col("p.payment_type").alias("payment_type"),
        F.col("p.merchant_country").alias("merchant_country"),
        F.col("s.ip_country").alias("ip_country"),
        F.col("s.vpn_flag").alias("vpn_flag"),
        F.col("s.failed_login_count_1h").alias("failed_login_count_1h"),
        (F.to_date("s.ingest_time") > F.to_date("p.event_time")).alias("late_signal"),
        F.col("p.is_fraud_label").alias("is_fraud_label"),
        F.col("s.signal_id").alias("signal_id"),
        F.col("s.geo_country").alias("geo_country"),
        F.col("p.party_id").alias("party_id"),
        F.col("p.merchant_country").isNull().alias("null_merchant_country"),
    )
)

silver.write.mode("overwrite").format("delta").save(silver_path)

print("payments", payments.count())
print("signals", signals.count())
print("silver", silver.count())
print("late_signal", silver.filter(F.col("late_signal") == True).count())
print("null merchant", silver.filter(F.col("merchant_country").isNull()).count())

display(
    silver.filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600")).orderBy(
        "payment_id"
    )
)
