"""Bronze, silver, and fraud-scoring transforms for the payment stream."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"
# Observed late signals arrive up to 22 hours after payment event time.
# The watermark covers this bounded replay so a catch-up batch cannot drop
# October payments after November events have already landed.
JOIN_WATERMARK = "60 days"


def parse_payments(raw: DataFrame) -> DataFrame:
    merchant = F.trim(F.col("merchant_country"))
    return (
        raw.withColumn("event_time", F.to_timestamp("event_time", TIMESTAMP_FORMAT))
        .withColumn(
            "merchant_country",
            F.when(merchant.isNull() | (merchant == ""), F.lit(None).cast("string")).otherwise(merchant),
        )
        .withColumn("bronze_landed_at", F.current_timestamp())
    )


def parse_device_signals(raw: DataFrame) -> DataFrame:
    return (
        raw.withColumn("event_time", F.to_timestamp("event_time", TIMESTAMP_FORMAT))
        .withColumn("ingest_time", F.to_timestamp("ingest_time", TIMESTAMP_FORMAT))
        .withColumn("bronze_landed_at", F.current_timestamp())
    )


def join_payments_to_signals(payments: DataFrame, signals: DataFrame) -> DataFrame:
    """Stream-stream join on payment_id that keeps next-day device signals."""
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
        F.col("s.event_time").alias("signal_event_time"),
        F.col("p.party_id").alias("party_id"),
        F.col("p.debit_account_id").alias("debit_account_id"),
        F.col("p.amount_gbp").alias("amount_gbp"),
        F.col("p.payment_type").alias("payment_type"),
        F.col("p.channel").alias("payment_channel"),
        F.col("p.device_id").alias("payment_device_id"),
        F.col("p.merchant_country").alias("merchant_country"),
        F.col("s.signal_id").alias("signal_id"),
        F.col("s.device_id").alias("signal_device_id"),
        F.col("s.ip_country").alias("ip_country"),
        F.col("s.geo_country").alias("geo_country"),
        F.col("s.vpn_flag").alias("vpn_flag"),
        F.col("s.emulator_flag").alias("emulator_flag"),
        F.col("s.failed_login_count_1h").alias("failed_login_count_1h"),
        F.col("s.device_os").alias("device_os"),
        F.col("s.session_id").alias("session_id"),
        F.col("s.channel").alias("signal_channel"),
        F.col("p.is_fraud_label").alias("is_fraud_label"),
        (F.to_date("s.ingest_time") > F.to_date("p.event_time")).alias("late_signal"),
        F.col("p.merchant_country").isNull().alias("null_merchant_country"),
    )


def score_fraud(joined: DataFrame) -> DataFrame:
    """Score from joined payment and device fields. is_fraud_label is not used."""
    merchant_us_or_missing = F.col("merchant_country").isNull() | (F.col("merchant_country") == "US")
    fraud_rule_hit = (
        (F.col("payment_type") == "CARD_PURCHASE")
        & merchant_us_or_missing
        & (F.col("ip_country") == "US")
        & (F.col("vpn_flag") == F.lit(True))
        & (F.col("failed_login_count_1h") == 3)
    )
    return joined.withColumn("fraud_rule_hit", fraud_rule_hit).select(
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
        "null_merchant_country",
        "signal_id",
        "party_id",
        "geo_country",
        "emulator_flag",
        "is_fraud_label",
    )
