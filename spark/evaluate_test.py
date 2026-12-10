import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator

BASE_DIR = Path(__file__).resolve().parent.parent

spark = SparkSession.builder \
    .appName("PredictStream-FinalEvaluation") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# Load selected model configuration
with open(BASE_DIR / "models" / "best_model_config.json") as file:
    config = json.load(file)

model_name = config["model"]
critical_threshold = config["threshold"]
warning_threshold = 0.30

model = PipelineModel.load(
    str(BASE_DIR / "models" / model_name)
)


# Load independent test dataset
df = spark.read.csv(
    str(BASE_DIR / "data" / "test.csv"),
    header=True,
    inferSchema=True
)

df = df.select(
    F.col("UDI").alias("udi"),
    F.col("Product ID").alias("product_id"),
    F.col("Type").alias("type"),
    F.col("Air temperature [K]").cast("double")
        .alias("air_temperature"),
    F.col("Process temperature [K]").cast("double")
        .alias("process_temperature"),
    F.col("Rotational speed [rpm]").cast("int")
        .alias("rotational_speed"),
    F.col("Torque [Nm]").cast("double")
        .alias("torque"),
    F.col("Tool wear [min]").cast("int")
        .alias("tool_wear"),
    F.col("Machine failure").cast("double")
        .alias("actual_failure")
)


# Generate predictions
predictions = model.transform(df).withColumn(
    "risk_score",
    vector_to_array("probability")[1]
)

predictions = predictions.withColumn(
    "risk_level",
    F.when(
        F.col("risk_score") >= critical_threshold,
        "CRITICAL"
    ).when(
        F.col("risk_score") >= warning_threshold,
        "WARNING"
    ).otherwise("NORMAL")
).cache()


# Evaluate selected thresholds
results = []

for threshold in [warning_threshold, critical_threshold]:

    rows = predictions.select(
        "actual_failure", "risk_score"
    ).collect()

    tp = tn = fp = fn = 0

    for row in rows:

        actual = int(row["actual_failure"])
        predicted = int(row["risk_score"] >= threshold)

        if actual == 1 and predicted == 1:
            tp += 1
        elif actual == 0 and predicted == 0:
            tn += 1
        elif actual == 0 and predicted == 1:
            fp += 1
        else:
            fn += 1

    accuracy = (tp + tn) / len(rows)

    precision = tp / (tp + fp) if tp + fp else 0

    recall = tp / (tp + fn) if tp + fn else 0

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0
    )

    result = {
        "model": model_name,
        "threshold": threshold,
        "accuracy": accuracy,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn
    }

    results.append(result)

    print("\n" + "=" * 45)
    print(f"TEST RESULTS - Threshold: {threshold}")
    print("=" * 45)
    print(json.dumps(result, indent=4))


# Threshold-independent metrics
roc_auc = BinaryClassificationEvaluator(
    labelCol="actual_failure",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderROC"
).evaluate(predictions)

pr_auc = BinaryClassificationEvaluator(
    labelCol="actual_failure",
    rawPredictionCol="rawPrediction",
    metricName="areaUnderPR"
).evaluate(predictions)

print(f"\nROC-AUC: {roc_auc:.4f}")
print(f"PR-AUC: {pr_auc:.4f}")


# Risk level distribution
print("\nRISK LEVEL DISTRIBUTION")

predictions.groupBy(
    "risk_level",
    "actual_failure"
).count().orderBy(
    "risk_level",
    "actual_failure"
).show()


# Save final test metrics
with open(
    BASE_DIR / "models" / "test_metrics.json",
    "w"
) as file:

    json.dump({
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "threshold_results": results
    }, file, indent=4)


# Save deployment configuration
with open(
    BASE_DIR / "models" / "deployment_config.json",
    "w"
) as file:

    json.dump({
        "model": model_name,
        "warning_threshold": warning_threshold,
        "critical_threshold": critical_threshold
    }, file, indent=4)


predictions.unpersist()

print("\nFinal evaluation completed.")

spark.stop()
