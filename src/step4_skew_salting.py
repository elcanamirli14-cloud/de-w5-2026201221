import os, time
from pyspark.sql import SparkSession, functions as F

os.environ.pop("SPARK_LOCAL_IP", None)

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("w5_2026201221")
    .config("spark.driver.memory", "4g")
    .config("spark.ui.port", "4040")
    .config("spark.driver.bindAddress", "0.0.0.0")
    
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

trips_clean = (
    spark.read.parquet("trips_2026201221")
    .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
    .withColumn("payment", F.lower(F.trim(F.col("payment"))))
)
zones = spark.read.option("header", True).option("inferSchema", True).csv("zones_2026201221.csv")

# 1. Skew yaradan zonanı və faiz payını tap
spark.sparkContext.setJobDescription("addim 4 - hot zone tapilmasi")
total_clean = trips_clean.count()
zone_dist = (
    trips_clean.groupBy("pickup_zone")
    .agg(F.count("*").alias("trip_count"))
    .join(F.broadcast(zones), F.col("pickup_zone") == F.col("zone_id"), "left")
    .withColumn("share_pct", F.round(F.col("trip_count") / F.lit(total_clean) * 100, 2))
    .orderBy(F.desc("trip_count"))
)
print("=== TOP 5 ZONA (SKEW ANALİZİ) ===")
zone_dist.select("pickup_zone", "district", "trip_count", "share_pct").show(5, truncate=False)

# 2. Məsləhət: spark_partition_id() ilə hash-partition paylanmasını rəqəmlə gör
spark.sparkContext.setJobDescription("addim 4 - spark_partition_id paylanmasi")
part_dist = (
    trips_clean.repartition(16, "pickup_zone")
    .withColumn("pid", F.spark_partition_id())
    .groupBy("pid")
    .agg(F.count("*").alias("rows_in_partition"))
    .orderBy(F.desc("rows_in_partition"))
)
print("=== PARTITION PAYLANMASI (repartition 16 by pickup_zone) ===")
part_dist.show(16, truncate=False)

# 3. Skew-lu groupBy (AQE OFF — Spark UI-da task müddəti fərqini görmək üçün)
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.sparkContext.setJobDescription("addim 4a - skew groupBy (AQE off)")
t0 = time.perf_counter()
df_skew = (
    trips_clean.groupBy("pickup_zone")
    .agg(
        F.count("*").alias("trip_count"),
        F.countDistinct("trip_id").alias("unique_trips"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )
)
res_skew = df_skew.orderBy("pickup_zone").collect()
t_skew_off = time.perf_counter() - t0

# 4. Salting ilə 2 mərhələli aqreqasiya (SALT = 16, AQE OFF)
SALT = 16
spark.sparkContext.setJobDescription("addim 4b - salted 2-stage groupBy (AQE off)")
t0 = time.perf_counter()
df_salted = (
    trips_clean
    .withColumn("salt", F.pmod(F.col("trip_id"), F.lit(SALT)))
    .groupBy("pickup_zone", "salt")
    .agg(
        F.count("*").alias("cnt"),
        F.countDistinct("trip_id").alias("uniq_cnt"),
        F.sum("fare").alias("sum_fare"),
        F.sum("distance_km").alias("sum_dist"),
    )
    .groupBy("pickup_zone")
    .agg(
        F.sum("cnt").alias("trip_count"),
        F.sum("uniq_cnt").alias("unique_trips"),
        F.round(F.sum("sum_fare"), 2).alias("total_revenue"),
        F.round(F.sum("sum_dist") / F.sum("cnt"), 3).alias("avg_distance_km"),
    )
)
res_salted = df_salted.orderBy("pickup_zone").collect()
t_salted_off = time.perf_counter() - t0

# 5. Məsləhət: AQE ON ilə eyni skew-lu groupBy
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.sparkContext.setJobDescription("addim 4c - skew groupBy (AQE on)")
t0 = time.perf_counter()
res_aqe = (
    trips_clean.groupBy("pickup_zone")
    .agg(
        F.count("*").alias("trip_count"),
        F.countDistinct("trip_id").alias("unique_trips"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )
    .orderBy("pickup_zone")
    .collect()
)
t_skew_on = time.perf_counter() - t0

# Nəticələrin eyniliyini yoxla
exact_match = (res_skew == res_salted)
max_rev_diff = max(abs(a["total_revenue"] - b["total_revenue"]) for a, b in zip(res_skew, res_salted))
max_dist_diff = max(abs(a["avg_distance_km"] - b["avg_distance_km"]) for a, b in zip(res_skew, res_salted))

print("=== SKEW vs SALTING MÜQAYİSƏSİ ===")
print(f"Skew groupBy (AQE off)     : {t_skew_off:.3f} s")
print(f"Salted 2-stage (SALT={SALT}) : {t_salted_off:.3f} s")
print(f"Skew groupBy (AQE on)      : {t_skew_on:.3f} s")
print(f"Sürətlənmə (Skew / Salted) : {t_skew_off / t_salted_off:.2f}x")
print(f"Nəticələr tam eynidir?     : {exact_match} (max_rev_diff={max_rev_diff:.4f}, max_dist_diff={max_dist_diff:.4f})")

print("\n>>> Spark UI URL:", spark.sparkContext.uiWebUrl)
input(">>> Şəkilləri çəkəndən sonra dayandırmaq üçün Enter bas...")
spark.stop()
