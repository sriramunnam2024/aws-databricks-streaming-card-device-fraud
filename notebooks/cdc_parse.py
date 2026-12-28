# Databricks notebook source
# MAGIC %md
# MAGIC # Debezium CDC parse helpers
# MAGIC
# MAGIC Shared by the bronze notebook and the Lakeflow pipeline.
# MAGIC Kafka values are Debezium envelopes. The row is in `payload.after`.

# COMMAND ----------

import base64

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

PAYMENT_TOPIC = "fraud.public.payment_authorized"
SIGNAL_TOPIC = "fraud.public.device_signal"
JOIN_WATERMARK = "60 days"

AMOUNT_SCHEMA = StructType(
    [
        StructField("scale", IntegerType(), True),
        StructField("value", StringType(), True),
    ]
)

PAYMENT_AFTER = StructType(
    [
        StructField("event_name", StringType(), True),
        StructField("event_time", LongType(), True),
        StructField("payment_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("debit_account_id", StringType(), True),
        StructField("amount_gbp", AMOUNT_SCHEMA, True),
        StructField("payment_type", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("merchant_country", StringType(), True),
        StructField("is_fraud_label", BooleanType(), True),
    ]
)

SIGNAL_AFTER = StructType(
    [
        StructField("signal_id", StringType(), True),
        StructField("payment_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("event_time", LongType(), True),
        StructField("ingest_time", LongType(), True),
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


def envelope(after_schema):
    return StructType(
        [
            StructField(
                "payload",
                StructType(
                    [
                        StructField("after", after_schema, True),
                        StructField("op", StringType(), True),
                    ]
                ),
                True,
            )
        ]
    )


@F.udf("double")
def decode_amount(scale, value):
    if scale is None or value is None:
        return None
    raw = base64.b64decode(value)
    unscaled = int.from_bytes(raw, "big", signed=True)
    return unscaled / (10 ** int(scale))


def kafka_raw(df):
    return df.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
    )


def parse_payments(raw):
    parsed = (
        raw.filter(F.col("topic") == PAYMENT_TOPIC)
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            F.from_json("value", envelope(PAYMENT_AFTER)).alias("cdc"),
        )
        .select("topic", "partition", "offset", "kafka_timestamp", "cdc.payload.after.*", "cdc.payload.op")
        .filter(F.col("payment_id").isNotNull())
        .withColumn("event_time", F.timestamp_micros("event_time"))
        .withColumn("amount_gbp", decode_amount("amount_gbp.scale", "amount_gbp.value"))
        .withColumn(
            "merchant_country",
            F.when(
                F.col("merchant_country").isNull() | (F.trim("merchant_country") == ""),
                F.lit(None).cast("string"),
            ).otherwise(F.trim("merchant_country")),
        )
    )
    return parsed


def parse_signals(raw):
    return (
        raw.filter(F.col("topic") == SIGNAL_TOPIC)
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            F.from_json("value", envelope(SIGNAL_AFTER)).alias("cdc"),
        )
        .select("topic", "partition", "offset", "kafka_timestamp", "cdc.payload.after.*", "cdc.payload.op")
        .filter(F.col("payment_id").isNotNull())
        .withColumn("event_time", F.timestamp_micros("event_time"))
        .withColumn("ingest_time", F.timestamp_micros("ingest_time"))
    )


def join_payments_to_signals(payments, signals):
    payment_stream = payments.withWatermark("event_time", JOIN_WATERMARK).alias("p")
    signal_stream = signals.withWatermark("ingest_time", JOIN_WATERMARK).alias("s")
    joined = payment_stream.join(
        signal_stream,
        F.expr(
            """
            p.payment_id = s.payment_id
            AND s.ingest_time >= p.event_time - interval 12 hours
            AND s.ingest_time <= p.event_time + interval 2 days
            """
        ),
        "inner",
    )
    return joined.select(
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


def score_fraud(joined):
    merchant_us_or_missing = F.col("merchant_country").isNull() | (F.col("merchant_country") == "US")
    fraud_rule_hit = (
        (F.col("payment_type") == "CARD_PURCHASE")
        & merchant_us_or_missing
        & (F.col("ip_country") == "US")
        & (F.col("vpn_flag") == F.lit(True))
        & (F.col("failed_login_count_1h") == 3)
    )
    return joined.withColumn("fraud_rule_hit", fraud_rule_hit)
