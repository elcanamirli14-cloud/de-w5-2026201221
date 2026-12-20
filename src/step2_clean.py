import os
from pyspark.sql import SparkSession, functions as F

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("w5_2026201221")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setJobDescription("addim 2 - temizleme")

trips = spark.read.parquet("trips_2026201221")
total_raw = trips.count()

null_counts = trips.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in trips.columns]).collect()[0].asDict()
neg_fare = trips.filter(F.col("fare") <= 0).count()
zero_dist = trips.filter(F.col("distance_km") <= 0).count()
invalid_any = trips.filter((F.col("fare") <= 0) | (F.col("distance_km") <= 0)).count()
bad_payment = trips.filter(F.col("payment") != F.lower(F.trim(F.col("payment")))).count()

print(f"Xam sətir sayı                : {total_raw:,}")
print(f"Null sayları                  : {null_counts}")
print(f"Etibarsız fare (<= 0)         : {neg_fare:,} ({neg_fare / total_raw * 100:.3f}%)")
print(f"Etibarsız distance_km (<= 0)  : {zero_dist:,} ({zero_dist / total_raw * 100:.4f}%)")
print(f"Cəmi silinən etibarsız gediş  : {invalid_any:,} ({invalid_any / total_raw * 100:.3f}%)")
print(f"Qeyri-standart payment ('CARD '): {bad_payment:,} ({bad_payment / total_raw * 100:.2f}%)")

print("\n--- PAYMENT (Təmizləmədən əvvəl) ---")
trips.groupBy(F.concat(F.lit("'"), F.col("payment"), F.lit("'")).alias("payment_raw")).count().orderBy(F.desc("count")).show(truncate=False)

clean = (
    trips
    .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
    .withColumn("payment", F.lower(F.trim(F.col("payment"))))
    .withColumn("day", F.to_date("pickup_ts"))
)

total_clean = clean.count()
print(f"Təmizlənmiş sətir sayı        : {total_clean:,} (itki: {total_raw - total_clean:,})")

print("\n--- PAYMENT (Təmizləmədən sonra: lower + trim) ---")
clean.groupBy("payment").count().orderBy(F.desc("count")).show(truncate=False)

spark.stop()
