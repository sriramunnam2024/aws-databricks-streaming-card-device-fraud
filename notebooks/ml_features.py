# Databricks notebook source
# MAGIC %md
# MAGIC # Shared fraud ML features
# MAGIC
# MAGIC Features come from joined payment and device fields.
# MAGIC `is_fraud_label` is the training target only. `fraud_rule_hit` is not a model feature.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

NUMERIC_FEATURES = [
    "amount_gbp",
    "failed_login_count_1h",
    "vpn_flag_int",
    "late_signal_int",
    "null_merchant_country_int",
]

CATEGORICAL_FEATURES = [
    "payment_type",
    "merchant_country_filled",
    "ip_country",
    "geo_country",
]


def load_scoring_frame(spark, catalog, schema, silver_path, gold_path):
    silver_table = f"{catalog}.{schema}.silver_payment_device"
    gold_table = f"{catalog}.{schema}.gold_fraud_scored"
    if spark.catalog.tableExists(silver_table):
        frame = spark.table(silver_table)
        source = silver_table
    elif spark.catalog.tableExists(gold_table):
        frame = spark.table(gold_table)
        source = gold_table
    else:
        try:
            frame = spark.read.format("delta").load(silver_path)
            source = silver_path
        except Exception:
            frame = spark.read.format("delta").load(gold_path)
            source = gold_path
    return frame, source


def prepare_features(df):
    merchant = F.coalesce(F.col("merchant_country"), F.lit("MISSING"))
    geo = F.col("geo_country") if "geo_country" in df.columns else F.lit("MISSING")
    prepared = (
        df.withColumn("merchant_country_filled", merchant)
        .withColumn("geo_country", F.coalesce(geo, F.lit("MISSING")))
        .withColumn("ip_country", F.coalesce(F.col("ip_country"), F.lit("MISSING")))
        .withColumn("payment_type", F.coalesce(F.col("payment_type"), F.lit("MISSING")))
        .withColumn("amount_gbp", F.coalesce(F.col("amount_gbp"), F.lit(0.0)))
        .withColumn("failed_login_count_1h", F.coalesce(F.col("failed_login_count_1h"), F.lit(0)))
        .withColumn("vpn_flag_int", F.coalesce(F.col("vpn_flag").cast("int"), F.lit(0)))
        .withColumn("late_signal_int", F.coalesce(F.col("late_signal").cast("int"), F.lit(0)))
        .withColumn(
            "null_merchant_country_int",
            F.when(F.col("merchant_country").isNull(), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn("label", F.col("is_fraud_label").cast("double"))
    )
    return prepared


def chronological_split(df, train_ratio=0.6, val_ratio=0.2):
    ordered = df.orderBy("event_time", "payment_id")
    total = ordered.count()
    train_end = int(total * train_ratio)
    val_end = int(total * (train_ratio + val_ratio))
    ranked = ordered.withColumn(
        "_rank",
        F.row_number().over(Window.orderBy("event_time", "payment_id")),
    )
    train = ranked.filter(F.col("_rank") <= train_end).drop("_rank")
    val = ranked.filter((F.col("_rank") > train_end) & (F.col("_rank") <= val_end)).drop("_rank")
    test = ranked.filter(F.col("_rank") > val_end).drop("_rank")
    return train, val, test, total
