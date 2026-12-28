from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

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
