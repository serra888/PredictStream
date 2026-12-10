import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array


BASE_DIR = Path(__file__).resolve().parent.parent

spark = SparkSession.builder \
    .appName("PredictStream-ThresholdOptimization") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# Load validation dataset
df = spark.read.csv(
    str(BASE_DIR / "data" / "validation.csv"),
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


# Load both trained models
models = {
    "logistic_regression": PipelineModel.load(
        str(BASE_DIR / "models" / "logistic_regression")
    ),
    "random_forest": PipelineModel.load(
        str(BASE_DIR / "models" / "random_forest")
    )
}

results = []


# Evaluate different thresholds
for model_name, model in models.items():

    predictions = model.transform(df).select(
        "actual_failure",
        vector_to_array("probability")[1]
            .alias("risk_score")
    ).collect()

    for i in range(5, 100, 5):

        threshold = i / 100

        tp = tn = fp = fn = 0

        for row in predictions:

            actual = int(row["actual_failure"])

            predicted = int(
                row["risk_score"] >= threshold
            )

            if actual == 1 and predicted == 1:
                tp += 1
            elif actual == 0 and predicted == 0:
                tn += 1
            elif actual == 0 and predicted == 1:
                fp += 1
            else:
                fn += 1

        precision = (
            tp / (tp + fp) if tp + fp else 0
        )

        recall = (
            tp / (tp + fn) if tp + fn else 0
        )

        f1 = (
            2 * precision * recall /
            (precision + recall)
            if precision + recall else 0
        )

        accuracy = (
            (tp + tn) / (tp + tn + fp + fn)
        )

        results.append({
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
        })


# Sort results by F1-score
results.sort(
    key=lambda x: x["f1"],
    reverse=True
)

print("\nTOP 10 CONFIGURATIONS")
print("-" * 85)

for result in results[:10]:

    print(
        f"{result['model']:22} | "
        f"Threshold: {result['threshold']:.2f} | "
        f"Precision: {result['precision']:.4f} | "
        f"Recall: {result['recall']:.4f} | "
        f"F1: {result['f1']:.4f}"
    )


# Select best F1 configuration
best = results[0]

print("\nBEST CONFIGURATION")
print(json.dumps(best, indent=4))


# Save results
with open(
    BASE_DIR / "models" / "threshold_results.json",
    "w"
) as file:
    json.dump(results, file, indent=4)


with open(
    BASE_DIR / "models" / "best_model_config.json",
    "w"
) as file:
    json.dump(best, file, indent=4)


spark.stop()
