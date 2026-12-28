# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming card and device fraud
# MAGIC
# MAGIC Synthetic UK retail-bank portfolio. Seed 42. Not a real bank.
# MAGIC
# MAGIC Reads payment authorizations and device signals as streams, joins on `payment_id`,
# MAGIC keeps late device signals and null merchant countries, and scores fraud from the
# MAGIC joined fields. `is_fraud_label` is the evaluation label only.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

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

params = {name: dbutils.widgets.get(name) for name in PARAM_NAMES}
missing = [name for name, value in params.items() if not value]
if missing:
    raise ValueError(f"Missing required job parameters: {', '.join(missing)}")

env = params["env"]
resource_mode = params["resource_mode"]
catalog = params["catalog"]
schema = params["schema"]
payment_path = params["payment_path"]
signal_path = params["signal_path"]
bronze_payment_path = params["bronze_payment_path"]
bronze_signal_path = params["bronze_signal_path"]
silver_path = params["silver_path"]
gold_path = params["gold_path"]
checkpoint_path = params["checkpoint_path"]
payment_stream_name = params["payment_stream_name"]
signal_stream_name = params["signal_stream_name"]

print(f"env={env} resource_mode={resource_mode} catalog={catalog}.{schema}")
print(f"payment_stream_name={payment_stream_name} signal_stream_name={signal_stream_name}")
print(f"payment_path={payment_path}")
print(f"signal_path={signal_path}")

if resource_mode == "dummy":
    dbutils.notebook.exit(
        f"{env} is configured with dummy resources. Streaming job skipped until real infra exists."
    )

# COMMAND ----------

PAYMENT_SCHEMA = StructType(
    [
        StructField("event_name", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("payment_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("debit_account_id", StringType(), True),
        StructField("amount_gbp", DoubleType(), True),
        StructField("payment_type", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("merchant_country", StringType(), True),
        StructField("is_fraud_label", BooleanType(), True),
    ]
)

DEVICE_SIGNAL_SCHEMA = StructType(
    [
        StructField("signal_id", StringType(), True),
        StructField("payment_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("ingest_time", StringType(), True),
        StructField("ip_country", StringType(), True),
        StructField("device_os", StringType(), True),
        StructField("app_version", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("geo_country", StringType(), True),
        StructField("vpn_flag", BooleanType(), True),
        StructField("emulator_flag", BooleanType(), True),
        StructField("failed_login_count_1h", IntegerType(), True),
        StructField("channel", StringType(), True),
        StructField("source_system", StringType(), True),
    ]
)

TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"
JOIN_WATERMARK = "60 days"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Replay landing tables
# MAGIC
# MAGIC Payments are ordered by `event_time`. Device signals are ordered by `ingest_time`.
# MAGIC On Databricks these JSONL files can be copied to DBFS or a volume, then read with Auto Loader.

# COMMAND ----------

payments_static = (
    spark.read.schema(PAYMENT_SCHEMA)
    .json(payment_path)
    .withColumn("event_time_ts", F.to_timestamp("event_time", TIMESTAMP_FORMAT))
    .orderBy("event_time_ts", "payment_id")
)
signals_static = (
    spark.read.schema(DEVICE_SIGNAL_SCHEMA)
    .json(signal_path)
    .withColumn("ingest_time_ts", F.to_timestamp("ingest_time", TIMESTAMP_FORMAT))
    .orderBy("ingest_time_ts", "signal_id")
)

landing_payment_path = f"{checkpoint_path}/landing/payments"
landing_signal_path = f"{checkpoint_path}/landing/device_signals"

(
    payments_static.drop("event_time_ts")
    .write.mode("overwrite")
    .json(landing_payment_path)
)
(
    signals_static.drop("ingest_time_ts")
    .write.mode("overwrite")
    .json(landing_signal_path)
)

# COMMAND ----------

def parse_payments(raw):
    merchant = F.trim(F.col("merchant_country"))
    return (
        raw.withColumn("event_time", F.to_timestamp("event_time", TIMESTAMP_FORMAT))
        .withColumn(
            "merchant_country",
            F.when(merchant.isNull() | (merchant == ""), F.lit(None).cast("string")).otherwise(merchant),
        )
    )


def parse_device_signals(raw):
    return raw.withColumn("event_time", F.to_timestamp("event_time", TIMESTAMP_FORMAT)).withColumn(
        "ingest_time", F.to_timestamp("ingest_time", TIMESTAMP_FORMAT)
    )


def read_stream(path, schema):
    reader = spark.readStream.schema(schema)
    try:
        return reader.format("cloudFiles").option("cloudFiles.format", "json").load(path)
    except Exception:
        return reader.json(path)


bronze_payments = parse_payments(read_stream(landing_payment_path, PAYMENT_SCHEMA))
bronze_signals = parse_device_signals(read_stream(landing_signal_path, DEVICE_SIGNAL_SCHEMA))

(
    bronze_payments.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}/bronze_payments")
    .trigger(availableNow=True)
    .start(bronze_payment_path)
    .awaitTermination()
)
(
    bronze_signals.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}/bronze_signals")
    .trigger(availableNow=True)
    .start(bronze_signal_path)
    .awaitTermination()
)

# COMMAND ----------

payments = (
    spark.readStream.format("delta")
    .load(bronze_payment_path)
    .withWatermark("event_time", JOIN_WATERMARK)
    .alias("p")
)
signals = (
    spark.readStream.format("delta")
    .load(bronze_signal_path)
    .withWatermark("ingest_time", JOIN_WATERMARK)
    .alias("s")
)

joined = payments.join(
    signals,
    F.expr(
        """
        p.payment_id = s.payment_id
        AND s.ingest_time >= p.event_time - interval 12 hours
        AND s.ingest_time <= p.event_time + interval 2 days
        """
    ),
    "inner",
).select(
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
)

(
    joined.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}/silver_join")
    .trigger(availableNow=True)
    .start(silver_path)
    .awaitTermination()
)

# COMMAND ----------

silver = spark.read.format("delta").load(silver_path)
merchant_us_or_missing = F.col("merchant_country").isNull() | (F.col("merchant_country") == "US")
scored = silver.withColumn(
    "fraud_rule_hit",
    (F.col("payment_type") == "CARD_PURCHASE")
    & merchant_us_or_missing
    & (F.col("ip_country") == "US")
    & (F.col("vpn_flag") == F.lit(True))
    & (F.col("failed_login_count_1h") == 3),
)

scored = scored.select(
    "payment_id",
    F.date_format("event_time", TIMESTAMP_FORMAT).alias("event_time"),
    F.date_format("ingest_time", TIMESTAMP_FORMAT).alias("ingest_time"),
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
    "geo_country",
)
scored.write.mode("overwrite").format("delta").save(gold_path)

# COMMAND ----------

display(
    scored.agg(
        F.count("*").alias("scored_rows"),
        F.sum(F.col("late_signal").cast("int")).alias("late_signals"),
        F.sum(F.col("fraud_rule_hit").cast("int")).alias("fraud_rule_hits"),
        F.sum(F.col("is_fraud_label").cast("int")).alias("fraud_labels"),
        F.sum(
            ((F.col("fraud_rule_hit") == True) & (F.col("is_fraud_label") == True)).cast("int")
        ).alias("true_positive"),
        F.sum(
            ((F.col("fraud_rule_hit") == True) & (F.col("is_fraud_label") == False)).cast("int")
        ).alias("false_positive"),
        F.sum(
            ((F.col("fraud_rule_hit") == False) & (F.col("is_fraud_label") == True)).cast("int")
        ).alias("false_negative"),
    )
)

display(scored.filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600")))
