from pyspark.sql import SparkSession
import os
print("SPARK_HOME =", repr(os.environ.get("SPARK_HOME")))
print("PYSPARK_SUBMIT_ARGS =", repr(os.environ.get("PYSPARK_SUBMIT_ARGS")))
spark = (
    SparkSession.builder
    .appName("MyApp")
    .master("local[*]")
    .getOrCreate()
)

# Your Spark code here

spark.stop()