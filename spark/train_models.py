from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    LogisticRegression,
    RandomForestClassifier
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator

from preprocessing import build_preprocessing


BASE_DIR = Path(__file__).resolve().parent.parent

spark = SparkSession.builder \
    .appName("PredictStream-ModelTraining") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# 1. Load and prepare dataset
def load_dataset(filename):

    df = spark.read.csv(
        str(BASE_DIR / "data" / filename),
        header=True,
        inferSchema=True
    )

    return df.select(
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


# 2. Class weighting
def add_class_weights(df):

    total = df.count()

    counts = {
        row["actual_failure"]: row["count"]
        for row in df.groupBy("actual_failure").count().collect()
    }

    weight_normal = total / (2 * counts[0.0])
    weight_failure = total / (2 * counts[1.0])

    print(f"Normal weight: {weight_normal:.4f}")
    print(f"Failure weight: {weight_failure:.4f}")

    return df.withColumn(
        "class_weight",
        F.when(
            F.col("actual_failure") == 1,
            weight_failure
        ).otherwise(weight_normal)
    )


# 3. Evaluation
def evaluate_model(model, dataset, model_name):

    predictions = model.transform(dataset)

    counts = predictions.agg(
        F.sum(F.when(
            (F.col("actual_failure") == 1) &
            (F.col("prediction") == 1), 1
        ).otherwise(0)).alias("tp"),

        F.sum(F.when(
            (F.col("actual_failure") == 0) &
            (F.col("prediction") == 0), 1
        ).otherwise(0)).alias("tn"),

        F.sum(F.when(
            (F.col("actual_failure") == 0) &
            (F.col("prediction") == 1), 1
        ).otherwise(0)).alias("fp"),

        F.sum(F.when(
            (F.col("actual_failure") == 1) &
            (F.col("prediction") == 0), 1
        ).otherwise(0)).alias("fn")

    ).first()

    tp = counts["tp"]
    tn = counts["tn"]
    fp = counts["fp"]
    fn = counts["fn"]

    accuracy = (tp + tn) / (tp + tn + fp + fn)

    precision = tp / (tp + fp) if tp + fp else 0

    recall = tp / (tp + fn) if tp + fn else 0

    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0
    )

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

    print("\n" + "=" * 45)
    print(model_name)
    print("=" * 45)

    print(f"Accuracy : {accuracy:.4f}")
    print(f"Precision: {precision:.4f}")
    print(f"Recall   : {recall:.4f}")
    print(f"F1 Score : {f1:.4f}")
    print(f"ROC-AUC  : {roc_auc:.4f}")
    print(f"PR-AUC   : {pr_auc:.4f}")

    print(f"TP: {tp} | TN: {tn}")
    print(f"FP: {fp} | FN: {fn}")

    return {
        "model": model_name,
        "accuracy": accuracy,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc
    }


# 4. Load datasets
train_df = load_dataset("train.csv")
validation_df = load_dataset("validation.csv")

train_df = add_class_weights(train_df).cache()

print("Training records:", train_df.count())
print("Validation records:", validation_df.count())


# 5. Logistic Regression
print("\nTraining Logistic Regression...")

lr = LogisticRegression(
    featuresCol="scaled_features",
    labelCol="actual_failure",
    weightCol="class_weight",
    maxIter=100,
    regParam=0.01
)

lr_pipeline = Pipeline(
    stages=build_preprocessing(scale=True) + [lr]
)

lr_model = lr_pipeline.fit(train_df)

lr_model.write().overwrite().save(
    str(BASE_DIR / "models" / "logistic_regression")
)

lr_metrics = evaluate_model(
    lr_model,
    validation_df,
    "Logistic Regression"
)


# 6. Random Forest
print("\nTraining Random Forest...")

rf = RandomForestClassifier(
    featuresCol="features",
    labelCol="actual_failure",
    weightCol="class_weight",
    numTrees=100,
    maxDepth=8,
    seed=42
)

rf_pipeline = Pipeline(
    stages=build_preprocessing(scale=False) + [rf]
)

rf_model = rf_pipeline.fit(train_df)

rf_model.write().overwrite().save(
    str(BASE_DIR / "models" / "random_forest")
)

rf_metrics = evaluate_model(
    rf_model,
    validation_df,
    "Random Forest"
)


# 7. Save validation results
import json

with open(
    BASE_DIR / "models" / "validation_metrics.json",
    "w"
) as file:

    json.dump(
        [lr_metrics, rf_metrics],
        file,
        indent=4
    )


train_df.unpersist()

print("\nModel training completed successfully.")

spark.stop()
