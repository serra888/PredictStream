from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PredictStream-Test") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Spark Version:", spark.version)

df = spark.read.csv(
    "data/train.csv",
    header=True,
    inferSchema=True
)

df.show(5)

print("Total records:", df.count())

df.printSchema()

spark.stop()
