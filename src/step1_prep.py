import os
from pyspark.sql import SparkSession

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("w5_2026201221")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setJobDescription("addim 1 - hazirliq")

trips = spark.read.parquet("trips_2026201221")
zones = spark.read.option("header", True).option("inferSchema", True).csv("zones_2026201221.csv")

print(f"App name       : {spark.sparkContext.appName}")
print(f"Spark version  : {spark.version}")
print(f"Trips rows     : {trips.count():,}")
print(f"Trips parts    : {trips.rdd.getNumPartitions()}")
print("\n--- TRIPS SCHEMA ---")
trips.printSchema()

print(f"Zones rows     : {zones.count():,}")
print("--- ZONES SCHEMA ---")
zones.printSchema()

spark.stop()
