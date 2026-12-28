"""Databricks / local Structured Streaming job for card and device fraud."""

from __future__ import annotations

import json
import os
import shutil
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.replay import feed_hour, prepare_replay
from src.schemas import DEVICE_SIGNAL_SCHEMA, PAYMENT_SCHEMA
from src.transforms import join_payments_to_signals, parse_device_signals, parse_payments, score_fraud
from src.verify import verify_scored_output

BRONZE_PAYMENT_SCHEMA = StructType(
    [
        StructField("event_name", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("payment_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("debit_account_id", StringType(), True),
        StructField("amount_gbp", DoubleType(), True),
        StructField("payment_type", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("merchant_country", StringType(), True),
        StructField("is_fraud_label", BooleanType(), True),
        StructField("bronze_landed_at", TimestampType(), True),
    ]
)

BRONZE_SIGNAL_SCHEMA = StructType(
    [
        StructField("signal_id", StringType(), True),
        StructField("payment_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("ingest_time", TimestampType(), True),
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
        StructField("bronze_landed_at", TimestampType(), True),
    ]
)


def project_root() -> Path:
    return Path(__file__).resolve().parents[1]


def configure_windows_hadoop() -> None:
    hadoop_home = project_root() / "tools" / "hadoop"
    winutils = hadoop_home / "bin" / "winutils.exe"
    if os.name == "nt" and winutils.exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["hadoop.home.dir"] = str(hadoop_home)
        bin_dir = str(hadoop_home / "bin")
        path = os.environ.get("PATH", "")
        if bin_dir not in path:
            os.environ["PATH"] = bin_dir + os.pathsep + path


def build_spark(app_name: str = "card-device-fraud-streaming") -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    configure_windows_hadoop()
    warehouse = (project_root() / "lake" / "spark-warehouse").as_posix()
    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", warehouse)
        .getOrCreate()
    )


def _posix(path: Path) -> str:
    return path.resolve().as_posix()


def read_payment_stream(spark: SparkSession, landing_dir: str) -> DataFrame:
    raw = (
        spark.readStream.schema(PAYMENT_SCHEMA)
        .option("maxFilesPerTrigger", 4)
        .json(landing_dir)
    )
    return parse_payments(raw)


def read_signal_stream(spark: SparkSession, landing_dir: str) -> DataFrame:
    raw = (
        spark.readStream.schema(DEVICE_SIGNAL_SCHEMA)
        .option("maxFilesPerTrigger", 4)
        .json(landing_dir)
    )
    return parse_device_signals(raw)


def start_pipeline_queries(
    spark: SparkSession,
    lake_root: Path,
    output_format: str = "parquet",
) -> list[StreamingQuery]:
    bronze_payments_path = lake_root / "bronze" / "payment_authorized"
    bronze_signals_path = lake_root / "bronze" / "device_signal"
    silver_path = lake_root / "silver" / "payment_device"
    for path in (bronze_payments_path, bronze_signals_path, silver_path):
        path.mkdir(parents=True, exist_ok=True)

    payments = read_payment_stream(spark, _posix(lake_root / "landing" / "payments"))
    signals = read_signal_stream(spark, _posix(lake_root / "landing" / "device_signals"))

    payment_query = (
        payments.writeStream.format(output_format)
        .outputMode("append")
        .option("checkpointLocation", _posix(lake_root / "checkpoints" / "bronze_payments"))
        .option("path", _posix(bronze_payments_path))
        .trigger(processingTime="1 second")
        .start()
    )
    signal_query = (
        signals.writeStream.format(output_format)
        .outputMode("append")
        .option("checkpointLocation", _posix(lake_root / "checkpoints" / "bronze_signals"))
        .option("path", _posix(bronze_signals_path))
        .trigger(processingTime="1 second")
        .start()
    )

    bronze_payments = spark.readStream.schema(BRONZE_PAYMENT_SCHEMA).parquet(_posix(bronze_payments_path))
    bronze_signals = spark.readStream.schema(BRONZE_SIGNAL_SCHEMA).parquet(_posix(bronze_signals_path))
    joined = join_payments_to_signals(bronze_payments, bronze_signals)
    silver_query = (
        joined.writeStream.format(output_format)
        .outputMode("append")
        .option("checkpointLocation", _posix(lake_root / "checkpoints" / "silver_join"))
        .option("path", _posix(silver_path))
        .trigger(processingTime="1 second")
        .start()
    )
    return [payment_query, signal_query, silver_query]


def score_silver_batch(spark: SparkSession, lake_root: Path, output_root: Path) -> str:
    silver = spark.read.parquet(_posix(lake_root / "silver" / "payment_device"))
    scored = score_fraud(silver)
    scored_path = output_root / "fraud_scored"
    scored.write.mode("overwrite").parquet(_posix(scored_path))
    scored.coalesce(1).write.mode("overwrite").json(_posix(output_root / "fraud_scored_json"))
    scored.select(
        "payment_id",
        "fraud_rule_hit",
        "is_fraud_label",
        "late_signal",
        "merchant_country",
        "payment_type",
        "ip_country",
        "vpn_flag",
        "failed_login_count_1h",
    ).write.mode("overwrite").parquet(_posix(output_root / "fraud_evaluation"))
    return _posix(scored_path)


def wait_for_count(spark: SparkSession, path: Path, expected: int, timeout_s: int = 180) -> int:
    deadline = time.time() + timeout_s
    last = 0
    posix = _posix(path)
    while time.time() < deadline:
        if path.exists() and any(p.suffix == ".parquet" or p.name.startswith("part-") for p in path.rglob("*")):
            try:
                last = spark.read.parquet(posix).count()
            except Exception:
                last = 0
            if last >= expected:
                return last
        time.sleep(1)
    return last


def stop_queries(queries: list[StreamingQuery]) -> None:
    for query in queries:
        if query.isActive:
            query.stop()
    for query in queries:
        query.awaitTermination(30)


def run_local_replay(spark: SparkSession | None = None) -> dict:
    root = project_root()
    lake_root = root / "lake"
    output_root = root / "output"
    owns_spark = spark is None
    spark = spark or build_spark()
    spark.sparkContext.setLogLevel("WARN")

    if lake_root.exists():
        shutil.rmtree(lake_root)
    if output_root.exists():
        shutil.rmtree(output_root)
    lake_root.mkdir(parents=True, exist_ok=True)
    output_root.mkdir(parents=True, exist_ok=True)

    replay_meta = prepare_replay(root, lake_root)
    hours = sorted(set(replay_meta["payment_hours"]) | set(replay_meta["signal_hours"]))

    queries = start_pipeline_queries(spark, lake_root)
    for hour in hours:
        feed_hour(lake_root, hour)
        time.sleep(0.05)

    payment_bronze = wait_for_count(spark, lake_root / "bronze" / "payment_authorized", 25080, timeout_s=600)
    signal_bronze = wait_for_count(spark, lake_root / "bronze" / "device_signal", 25080, timeout_s=600)
    silver_count = wait_for_count(spark, lake_root / "silver" / "payment_device", 25080, timeout_s=600)
    stop_queries(queries)

    payment_bronze = spark.read.parquet(_posix(lake_root / "bronze" / "payment_authorized")).count()
    signal_bronze = spark.read.parquet(_posix(lake_root / "bronze" / "device_signal")).count()
    silver_count = spark.read.parquet(_posix(lake_root / "silver" / "payment_device")).count()
    if min(payment_bronze, signal_bronze, silver_count) < 25080:
        raise RuntimeError(
            f"Streaming job did not complete: bronze payments={payment_bronze}, "
            f"bronze signals={signal_bronze}, silver={silver_count}"
        )

    scored_path = score_silver_batch(spark, lake_root, output_root)
    report = verify_scored_output(spark, scored_path, output_root / "run_report.json")
    report["runtime"] = {
        "engine": "local PySpark Structured Streaming",
        "spark_version": spark.version,
        "databricks_workspace_used": False,
        "databricks_workspace_reason": "CLI profile sec-free refresh token is invalid",
        "payment_bronze_rows": payment_bronze,
        "signal_bronze_rows": signal_bronze,
        "silver_join_rows": silver_count,
        "replay_hours": len(hours),
        "source": "local JSONL replay ordered by payment event_time and device ingest_time",
    }
    (output_root / "run_report.json").write_text(json.dumps(report, default=str, indent=2), encoding="utf-8")

    if owns_spark:
        spark.stop()
    return report
