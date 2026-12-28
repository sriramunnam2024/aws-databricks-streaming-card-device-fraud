"""Verify scored streaming output against the use-case checks."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


EXPECTED_JOIN_COUNT = 25080
EXPECTED_LATE_SIGNALS = 50
EXPECTED_FRAUD_LABELS = 56
LATE_EXAMPLE = "PAY00000500"
NULL_MERCHANT_EXAMPLE = "PAY00000700"
FRAUD_EXAMPLE = "PAY00001080"
NULL_MERCHANT_FRAUD = "PAY00012600"


def _row(df: DataFrame, payment_id: str) -> dict | None:
    rows = df.filter(F.col("payment_id") == payment_id).limit(1).collect()
    if not rows:
        return None
    return rows[0].asDict(recursive=True)


def verify_scored_output(spark: SparkSession, scored_path: str, report_path: Path) -> dict:
    scored = spark.read.parquet(scored_path)
    total = scored.count()
    distinct_payments = scored.select("payment_id").distinct().count()
    late_count = scored.filter(F.col("late_signal") == True).count()
    null_merchant_count = scored.filter(F.col("merchant_country").isNull()).count()
    label_count = scored.filter(F.col("is_fraud_label") == True).count()
    hit_count = scored.filter(F.col("fraud_rule_hit") == True).count()
    true_positive = scored.filter((F.col("fraud_rule_hit") == True) & (F.col("is_fraud_label") == True)).count()
    false_positive = scored.filter((F.col("fraud_rule_hit") == True) & (F.col("is_fraud_label") == False)).count()
    false_negative = scored.filter((F.col("fraud_rule_hit") == False) & (F.col("is_fraud_label") == True)).count()

    late_example = _row(scored, LATE_EXAMPLE)
    null_example = _row(scored, NULL_MERCHANT_EXAMPLE)
    fraud_example = _row(scored, FRAUD_EXAMPLE)
    null_fraud = _row(scored, NULL_MERCHANT_FRAUD)

    checks = {
        "join_count_25080": total == EXPECTED_JOIN_COUNT and distinct_payments == EXPECTED_JOIN_COUNT,
        "late_signals_50": late_count == EXPECTED_LATE_SIGNALS,
        "late_example_pay00000500": bool(late_example and late_example["late_signal"] is True),
        "null_merchant_pay00000700_kept": bool(
            null_example and null_example["merchant_country"] is None
        ),
        "late_example_source_timestamps": bool(
            late_example
            and str(late_example["event_time"]) == "2025-10-01 15:19:00"
            and str(late_example["ingest_time"]) == "2025-10-02 09:19:00"
        ),
        "fraud_example_pay00001080_hit": bool(
            fraud_example
            and fraud_example["fraud_rule_hit"] is True
            and fraud_example["is_fraud_label"] is True
        ),
        "null_merchant_fraud_pay00012600_kept_and_scored": bool(
            null_fraud
            and null_fraud["merchant_country"] is None
            and null_fraud["fraud_rule_hit"] is True
            and null_fraud["is_fraud_label"] is True
        ),
        "label_count_56": label_count == EXPECTED_FRAUD_LABELS,
        "label_comparison_exact_match": false_positive == 0 and false_negative == 0,
    }
    passed = all(checks.values())

    report = {
        "passed": passed,
        "scored_rows": total,
        "distinct_payment_ids": distinct_payments,
        "late_signal_rows": late_count,
        "null_merchant_country_rows": null_merchant_count,
        "is_fraud_label_true": label_count,
        "fraud_rule_hit_true": hit_count,
        "true_positive": true_positive,
        "false_positive": false_positive,
        "false_negative": false_negative,
        "checks": checks,
        "examples": {
            LATE_EXAMPLE: late_example,
            NULL_MERCHANT_EXAMPLE: null_example,
            FRAUD_EXAMPLE: fraud_example,
            NULL_MERCHANT_FRAUD: null_fraud,
        },
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, default=str, indent=2), encoding="utf-8")
    return report
