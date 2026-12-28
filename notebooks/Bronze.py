# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: Kafka Debezium to parsed payment and device tables
# MAGIC
# MAGIC Reads both Kafka topics, lands the raw CDC envelopes, and writes parsed
# MAGIC payment and device Delta tables. On serverless compute the stream uses
# MAGIC `availableNow`, so each run picks up records that arrived since the last checkpoint.

# COMMAND ----------

# MAGIC %run ./cdc_parse

# COMMAND ----------

PARAM_DEFAULTS = {
    "env": "dev",
    "resource_mode": "real",
    "kafka_bootstrap_servers": "kafka-dev-example:9094",
    "payment_topic": "fraud.public.payment_authorized",
    "signal_topic": "fraud.public.device_signal",
    "bronze_kafka_path": "s3://card-device-fraud-dev-example/dev/bronze/delta/kafka_events",
    "bronze_payment_path": "s3://card-device-fraud-dev-example/dev/bronze/delta/payment_authorized",
    "bronze_signal_path": "s3://card-device-fraud-dev-example/dev/bronze/delta/device_signal",
    "checkpoint_path": "s3://card-device-fraud-dev-example/dev/checkpoints",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

env = dbutils.widgets.get("env")
resource_mode = dbutils.widgets.get("resource_mode")
kafka_bootstrap_servers = dbutils.widgets.get("kafka_bootstrap_servers")
PAYMENT_TOPIC = dbutils.widgets.get("payment_topic")
SIGNAL_TOPIC = dbutils.widgets.get("signal_topic")
bronze_kafka_path = dbutils.widgets.get("bronze_kafka_path")
bronze_payment_path = dbutils.widgets.get("bronze_payment_path")
bronze_signal_path = dbutils.widgets.get("bronze_signal_path")
checkpoint_path = dbutils.widgets.get("checkpoint_path")

if resource_mode == "dummy":
    dbutils.notebook.exit(f"{env} is configured with dummy resources. Bronze job skipped.")

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "8")

# COMMAND ----------

raw_stream = kafka_raw(
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("subscribe", f"{PAYMENT_TOPIC},{SIGNAL_TOPIC}")
    .option("startingOffsets", "earliest")
    .load()
)

(
    raw_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}/bronze_kafka_events")
    .trigger(availableNow=True)
    .start(bronze_kafka_path)
    .awaitTermination()
)

# COMMAND ----------

landed = spark.read.format("delta").load(bronze_kafka_path)
payments = parse_payments(landed)
signals = parse_signals(landed)

payments.write.mode("overwrite").format("delta").save(bronze_payment_path)
signals.write.mode("overwrite").format("delta").save(bronze_signal_path)

print("kafka_events", landed.count())
print("payments", payments.count())
print("signals", signals.count())
print("blank merchant", payments.filter(F.col("merchant_country").isNull()).count())

display(landed.groupBy("topic").count())
display(payments.filter(F.col("payment_id").isin("PAY00000500", "PAY00000700", "PAY00001080", "PAY00012600")))
