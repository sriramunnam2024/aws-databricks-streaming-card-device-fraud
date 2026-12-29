# Databricks notebook source
# MAGIC %md
# MAGIC # Monitor pipeline table counts
# MAGIC
# MAGIC Run this after loading more PostgreSQL rows. Counts should rise
# MAGIC once the continuous pipeline picks up the new Kafka records.

# COMMAND ----------

from pyspark.sql import functions as F

PARAM_DEFAULTS = {
    "catalog": "fraud_dev",
    "schema": "card_device",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

TABLES = [
    f"{catalog}.{schema}.bronze_kafka_events",
    f"{catalog}.{schema}.bronze_payment_authorized",
    f"{catalog}.{schema}.bronze_device_signal",
    f"{catalog}.{schema}.silver_payment_device",
    f"{catalog}.{schema}.gold_fraud_scored",
    f"{catalog}.{schema}.gold_fraud_ml_scored",
]

rows = []
for table in TABLES:
    if spark.catalog.tableExists(table):
        rows.append((table, spark.table(table).count()))
    else:
        rows.append((table, None))

display(spark.createDataFrame(rows, "table_name string, row_count long"))

evaluation_table = f"{catalog}.{schema}.gold_fraud_evaluation"
gold_table = f"{catalog}.{schema}.gold_fraud_scored"

if spark.catalog.tableExists(evaluation_table):
    display(spark.table(evaluation_table))

if spark.catalog.tableExists(gold_table):
    display(
        spark.table(gold_table)
        .filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600"))
        .orderBy("payment_id")
    )
