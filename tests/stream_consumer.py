from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)

spark = SparkSession.builder \
    .appName("PredictStream-Consumer") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "3") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Incoming JSON schema
schema = StructType([
    StructField("udi", IntegerType(), False),
    StructField("product_id", StringType(), False),
    StructField("type", StringType(), False),
    StructField("air_temperature", DoubleType(), False),
    StructField("process_temperature", DoubleType(), False),
    StructField("rotational_speed", IntegerType(), False),
    StructField("torque", DoubleType(), False),
    StructField("tool_wear", IntegerType(), False),
    StructField("actual_failure", IntegerType(), True),
    StructField("event_time", TimestampType(), False)
])

# Read messages from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "machine-sensors") \
    .option("startingOffsets", "earliest") \
    .load()

# Convert Kafka binary messages to JSON columns
sensor_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data"),
    col("partition"),
    col("offset")
).select(
    "data.*",
    "partition",
    "offset"
)

# Display incoming records
query = sensor_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", "30") \
    .trigger(processingTime="5 seconds") \
    .start()

print("PredictStream Spark Consumer started.")
print("Waiting for Kafka messages...")

query.awaitTermination()
