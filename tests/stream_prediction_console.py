import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array


BASE_DIR = Path(__file__).resolve().parent.parent

# Load deployment configuration
with open(BASE_DIR / "models" / "deployment_config.json") as file:
    config = json.load(file)

MODEL_NAME = config["model"]
WARNING_THRESHOLD = config["warning_threshold"]
CRITICAL_THRESHOLD = config["critical_threshold"]


# Spark session
spark = SparkSession.builder \
    .appName("PredictStream-LivePrediction") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "3") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# Load trained pipeline
model = PipelineModel.load(
    str(BASE_DIR / "models" / MODEL_NAME)
)

print("Model loaded:", MODEL_NAME)
print("Warning threshold:", WARNING_THRESHOLD)
print("Critical threshold:", CRITICAL_THRESHOLD)


# Incoming sensor schema
schema = StructType([
    StructField("udi", IntegerType()),
    StructField("product_id", StringType()),
    StructField("type", StringType()),
    StructField("air_temperature", DoubleType()),
    StructField("process_temperature", DoubleType()),
    StructField("rotational_speed", IntegerType()),
    StructField("torque", DoubleType()),
    StructField("tool_wear", IntegerType()),
    StructField("actual_failure", IntegerType()),
    StructField("event_time", TimestampType())
])


# Read Kafka stream
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "machine-sensors") \
    .option("startingOffsets", "earliest") \
    .load()


# Parse JSON
sensor_df = kafka_df.select(
    F.from_json(
        F.col("value").cast("string"),
        schema
    ).alias("data"),
    F.col("partition"),
    F.col("offset")
).select(
    "data.*",
    "partition",
    "offset"
)


# Required fields
required_columns = [
    "udi",
    "product_id",
    "type",
    "air_temperature",
    "process_temperature",
    "rotational_speed",
    "torque",
    "tool_wear",
    "event_time"
]

sensor_df = sensor_df.dropna(
    subset=required_columns
)


# Process each micro-batch
def predict_batch(batch_df, batch_id):

    predictions = model.transform(batch_df)

    predictions = predictions.withColumn(
        "risk_score",
        vector_to_array("probability")[1]
    )

    predictions = predictions.withColumn(
        "risk_level",
        F.when(
            F.col("risk_score") >= CRITICAL_THRESHOLD,
            "CRITICAL"
        ).when(
            F.col("risk_score") >= WARNING_THRESHOLD,
            "WARNING"
        ).otherwise("NORMAL")
    )

    predictions = predictions.withColumn(
        "prediction",
        F.when(
            F.col("risk_score") >= CRITICAL_THRESHOLD,
            1
        ).otherwise(0)
    )

    predictions = predictions.withColumn(
        "processed_at",
        F.current_timestamp()
    )

    predictions = predictions.withColumn(
        "latency_seconds",
        F.col("processed_at").cast("double") -
        F.col("event_time").cast("double")
    )

    print("\n" + "=" * 65)
    print(f"PREDICTSTREAM - BATCH {batch_id}")
    print("=" * 65)

    predictions.select(
        "udi",
        "product_id",
        "torque",
        "tool_wear",
        F.round("risk_score", 4).alias("risk_score"),
        "risk_level",
        "prediction",
        "actual_failure"
    ).show(50, truncate=False)


# Start streaming query
query = sensor_df.writeStream \
    .foreachBatch(predict_batch) \
    .outputMode("append") \
    .option(
        "checkpointLocation",
        str(BASE_DIR / "checkpoints" / "prediction_test")
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

print("\nPredictStream Live Prediction started.")
print("Waiting for incoming sensor data...")

query.awaitTermination()
