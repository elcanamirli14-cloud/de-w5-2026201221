import os, time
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

trips_clean = (
    spark.read.parquet("trips_2026201221")
    .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
    .withColumn("payment", F.lower(F.trim(F.col("payment"))))
    .withColumn("day", F.to_date("pickup_ts"))
)
zones = spark.read.option("header", True).option("inferSchema", True).csv("zones_2026201221.csv")

# 1. Broadcast Join (DataFrame API)
spark.sparkContext.setJobDescription("addim 3 - broadcast join DF")
t0 = time.perf_counter()
df_bcast = (
    trips_clean.join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")
    .groupBy("district", "day")
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )
)
res_df = df_bcast.orderBy("district", "day").collect()
t_bcast = time.perf_counter() - t0

print("=== EXPLAIN (FORMATTED) — BROADCAST JOIN ===")
df_bcast.explain("formatted")

# 2. Eyni sorğu Spark SQL ilə
spark.sparkContext.setJobDescription("addim 3 - spark sql broadcast")
trips_clean.createOrReplaceTempView("trips_clean")
zones.createOrReplaceTempView("zones")

t0 = time.perf_counter()
df_sql = spark.sql("""
    SELECT /*+ BROADCAST(z) */
        z.district,
        t.day,
        COUNT(*) AS trip_count,
        ROUND(SUM(t.fare), 2) AS total_revenue,
        ROUND(AVG(t.distance_km), 3) AS avg_distance_km
    FROM trips_clean t
    INNER JOIN zones z ON t.pickup_zone = z.zone_id
    GROUP BY z.district, t.day
""")
res_sql = df_sql.orderBy("district", "day").collect()
t_sql = time.perf_counter() - t0

# 3. Broadcast-sız variant (SortMergeJoin müqayisəsi)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.sparkContext.setJobDescription("addim 3 - non-broadcast join")

t0 = time.perf_counter()
df_nobcast = (
    trips_clean.join(zones, trips_clean.pickup_zone == zones.zone_id, "inner")
    .groupBy("district", "day")
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )
)
res_nobcast = df_nobcast.orderBy("district", "day").collect()
t_nobcast = time.perf_counter() - t0

print("\n=== EXPLAIN (FORMATTED) — NON-BROADCAST JOIN ===")
df_nobcast.explain("formatted")

print("\n=== MÜQAYİSƏ XÜLASƏSİ ===")
print(f"Broadcast DF müddəti     : {t_bcast:.3f} s  | qrup sayı: {len(res_df)}")
print(f"Broadcast Spark SQL      : {t_sql:.3f} s  | qrup sayı: {len(res_sql)}")
print(f"Non-Broadcast müddəti    : {t_nobcast:.3f} s  | qrup sayı: {len(res_nobcast)}")
print(f"DF == SQL eynidir?       : {res_df == res_sql}")
print(f"DF == Non-Broadcast?     : {res_df == res_nobcast}")
print(f"Sürətlənmə (Non-B / B)   : {t_nobcast / t_bcast:.2f}x")

print("\n--- Nümunə nəticələr (Top 10 gəlir üzrə) ---")
df_bcast.orderBy(F.desc("total_revenue")).show(10, truncate=False)

spark.stop()
