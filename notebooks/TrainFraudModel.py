# Databricks notebook source
# MAGIC %md
# MAGIC # Train downstream fraud models
# MAGIC
# MAGIC This job trains after the gold rule score. The rule remains the operational
# MAGIC decision. The model learns from joined payment and device fields and writes
# MAGIC a probability score.
# MAGIC
# MAGIC `is_fraud_label` is the training target. It is not used by the rule job.

# COMMAND ----------

# MAGIC %run ./ml_features

# COMMAND ----------

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import functions as F
import mlflow
import mlflow.spark

PARAM_DEFAULTS = {
    "env": "dev",
    "resource_mode": "real",
    "catalog": "fraud_dev",
    "schema": "card_device",
    "silver_path": "s3://card-device-fraud-dev-example/dev/silver/delta/payment_device",
    "gold_path": "s3://card-device-fraud-dev-example/dev/gold/delta/fraud_scored",
    "model_path": "/Volumes/fraud_dev/card_device/fraud_models/fraud_ml",
}

for name, default in PARAM_DEFAULTS.items():
    dbutils.widgets.text(name, default)

env = dbutils.widgets.get("env")
resource_mode = dbutils.widgets.get("resource_mode")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
silver_path = dbutils.widgets.get("silver_path")
gold_path = dbutils.widgets.get("gold_path")
model_path = dbutils.widgets.get("model_path")

if resource_mode == "dummy":
    dbutils.notebook.exit(f"{env} is configured with dummy resources. Model training skipped.")

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load joined rows and inspect the target
# MAGIC
# MAGIC Fraud is rare in this portfolio, so accuracy alone is not a useful metric.

# COMMAND ----------

raw, source = load_scoring_frame(spark, catalog, schema, silver_path, gold_path)
prepared = prepare_features(raw).filter(F.col("label").isNotNull())

print("source", source)
display(
    prepared.agg(
        F.count("*").alias("rows"),
        F.sum("label").alias("fraud_labels"),
        F.sum(F.col("merchant_country").isNull().cast("int")).alias("null_merchant_country"),
        F.sum(F.col("amount_gbp").isNull().cast("int")).alias("null_amount"),
    )
)
display(prepared.groupBy("payment_type", "label").count().orderBy("payment_type", "label"))

# COMMAND ----------

# MAGIC %md
# MAGIC The labeled fraud rows are a small minority. Missing merchant country is kept
# MAGIC as `MISSING` because the contract requires those payments to stay in the score.

# COMMAND ----------

train_df, val_df, test_df, total = chronological_split(prepared)
print("total", total)
print("train", train_df.count(), "fraud", train_df.filter(F.col("label") == 1).count())
print("val", val_df.count(), "fraud", val_df.filter(F.col("label") == 1).count())
print("test", test_df.count(), "fraud", test_df.filter(F.col("label") == 1).count())

if train_df.filter(F.col("label") == 1).count() == 0:
    raise ValueError("Training split has no fraud labels. Load more labeled rows before training.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fit preprocessing on the training split only
# MAGIC
# MAGIC The chronological split happens before encoding and assembly. Validation and
# MAGIC test rows are transformed with the training pipeline.

# COMMAND ----------

fraud_count = train_df.filter(F.col("label") == 1).count()
nonfraud_count = train_df.filter(F.col("label") == 0).count()
positive_weight = float(nonfraud_count) / float(fraud_count)
train_weighted = train_df.withColumn(
    "class_weight",
    F.when(F.col("label") == 1, F.lit(positive_weight)).otherwise(F.lit(1.0)),
)

indexers = [
    StringIndexer(inputCol=col, outputCol=f"{col}_idx", handleInvalid="keep")
    for col in CATEGORICAL_FEATURES
]
encoders = [
    OneHotEncoder(inputCol=f"{col}_idx", outputCol=f"{col}_oh")
    for col in CATEGORICAL_FEATURES
]
assembler = VectorAssembler(
    inputCols=NUMERIC_FEATURES + [f"{col}_oh" for col in CATEGORICAL_FEATURES],
    outputCol="features",
    handleInvalid="keep",
)

evaluator_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
evaluator_roc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")


def classification_counts(pred):
    return pred.agg(
        F.count("*").alias("rows"),
        F.sum(((F.col("prediction") == 1) & (F.col("label") == 1)).cast("int")).alias("tp"),
        F.sum(((F.col("prediction") == 1) & (F.col("label") == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("prediction") == 0) & (F.col("label") == 1)).cast("int")).alias("fn"),
        F.sum(((F.col("prediction") == 0) & (F.col("label") == 0)).cast("int")).alias("tn"),
    )


def score_model(model, frame):
    pred = model.transform(frame)
    counts = classification_counts(pred).collect()[0].asDict()
    precision = counts["tp"] / (counts["tp"] + counts["fp"]) if (counts["tp"] + counts["fp"]) else 0.0
    recall = counts["tp"] / (counts["tp"] + counts["fn"]) if (counts["tp"] + counts["fn"]) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    metrics = {
        "area_under_pr": float(evaluator_pr.evaluate(pred)),
        "area_under_roc": float(evaluator_roc.evaluate(pred)),
        "precision": float(precision),
        "recall": float(recall),
        "f1": float(f1),
        **{k: int(v) for k, v in counts.items()},
    }
    return pred, metrics


candidates = {
    "logistic_regression": LogisticRegression(
        featuresCol="features",
        labelCol="label",
        weightCol="class_weight",
        maxIter=50,
    ),
    "random_forest": RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        weightCol="class_weight",
        numTrees=50,
        maxDepth=6,
        seed=42,
    ),
}

# COMMAND ----------

mlflow.set_experiment(f"/Shared/card-device-fraud-{env}-ml")
results = []
fitted = {}

with mlflow.start_run(run_name=f"{env}-fraud-model-compare"):
    mlflow.log_param("source", source)
    mlflow.log_param("train_rows", train_df.count())
    mlflow.log_param("positive_weight", positive_weight)
    for name, estimator in candidates.items():
        pipeline = Pipeline(stages=indexers + encoders + [assembler, estimator])
        model = pipeline.fit(train_weighted)
        _, val_metrics = score_model(model, val_df)
        fitted[name] = model
        results.append((name, val_metrics))
        for metric_name, metric_value in val_metrics.items():
            mlflow.log_metric(f"{name}_val_{metric_name}", metric_value)
        print(name, val_metrics)

best_name = sorted(results, key=lambda item: (item[1]["f1"], item[1]["area_under_pr"]), reverse=True)[0][0]
best_model = fitted[best_name]
print("selected", best_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation comparison
# MAGIC
# MAGIC The selected model is the one with the best validation F1, then PR-AUC.
# MAGIC Recall matters more than accuracy because a missed fraud is costlier than a
# MAGIC review of a genuine payment.

# COMMAND ----------

display(spark.createDataFrame([(name, metrics["area_under_pr"], metrics["area_under_roc"], metrics["precision"], metrics["recall"], metrics["f1"], metrics["tp"], metrics["fp"], metrics["fn"], metrics["tn"]) for name, metrics in results],
    "model string, area_under_pr double, area_under_roc double, precision double, recall double, f1 double, tp long, fp long, fn long, tn long"))

# COMMAND ----------

test_pred, test_metrics = score_model(best_model, test_df)
print("test", test_metrics)
display(classification_counts(test_pred))
display(
    test_pred.select(
        "payment_id",
        "event_time",
        "payment_type",
        "merchant_country",
        "ip_country",
        "vpn_flag",
        "failed_login_count_1h",
        "label",
        "prediction",
        "probability",
    ).orderBy(F.desc("label"), "payment_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test holdout
# MAGIC
# MAGIC These rows are later in time than training and validation. The confusion
# MAGIC matrix is the check that the model still finds fraud after the cutoff.

# COMMAND ----------

best_model.write().overwrite().save(model_path)
spark.createDataFrame(
    [(best_name, model_path, source, test_metrics["f1"], test_metrics["recall"], test_metrics["precision"])],
    "model_name string, model_path string, source string, test_f1 double, test_recall double, test_precision double",
).write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.gold_fraud_ml_model")

print("saved", best_name, model_path)
dbutils.notebook.exit(best_name)
