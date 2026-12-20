import os, time
from pathlib import Path
import duckdb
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

raw = spark.read.parquet("trips_2026201221")
zones = spark.read.option("header", True).option("inferSchema", True).csv("zones_2026201221.csv")

# Hesabat üçün Step 2 + Hot Zone xülasəsi
total_raw = raw.count()
neg_fare = raw.filter(F.col("fare") <= 0).count()
zero_dist = raw.filter(F.col("distance_km") <= 0).count()
invalid_any = raw.filter((F.col("fare") <= 0) | (F.col("distance_km") <= 0)).count()
bad_pay = raw.filter(F.col("payment") != F.lower(F.trim(F.col("payment")))).count()

trips_clean = (
    raw.filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
    .withColumn("payment", F.lower(F.trim(F.col("payment"))))
    .withColumn("day", F.to_date("pickup_ts"))
)
total_clean = trips_clean.count()

hot_row = (
    trips_clean.groupBy("pickup_zone").count()
    .join(F.broadcast(zones), F.col("pickup_zone") == F.col("zone_id"), "left")
    .orderBy(F.desc("count"))
    .first()
)
print("=== HESABAT XÜLASƏSİ (STEP 2 & HOT ZONE) ===")
print(f"Raw={total_raw:,} | Clean={total_clean:,} | fare<=0={neg_fare:,} | dist<=0={zero_dist:,} | invalid={invalid_any:,} | bad_pay={bad_pay:,}")
print(f"Hot zone: zone_id={hot_row['pickup_zone']} ({hot_row['district']}) | rows={hot_row['count']:,} ({hot_row['count']/total_clean*100:.2f}%)")

# --- TAPŞIRIQ 5A: shuffle.partitions = 200 vs 8 (AQE off) ---
spark.conf.set("spark.sql.adaptive.enabled", "false")
results_parts = {}
for p in (200, 8):
    spark.conf.set("spark.sql.shuffle.partitions", str(p))
    spark.sparkContext.setJobDescription(f"addim 5a - shuffle.partitions={p}")
    t0 = time.perf_counter()
    agg_df = (
        trips_clean.join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")
        .groupBy("district", "day")
        .agg(F.count("*").alias("cnt"), F.sum("fare").alias("rev"))
    )
    out_parts = agg_df.rdd.getNumPartitions()
    rows = agg_df.collect()
    dt = time.perf_counter() - t0
    results_parts[p] = (dt, out_parts, len(rows))

print("\n=== TAPŞIRIQ 5A: spark.sql.shuffle.partitions (AQE off) ===")
for p, (dt, op, n) in results_parts.items():
    print(f"shuffle.partitions={p:<3} -> {dt:.3f} s | çıxış partition={op} | qrup={n}")

# --- TAPŞIRIQ 5B: cache() onsuz vs ilə ---
spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.adaptive.enabled", "true")

joined = trips_clean.join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")

spark.sparkContext.setJobDescription("addim 5b - nocache agg1")
t0 = time.perf_counter()
_ = joined.groupBy("district", "day").agg(F.count("*").alias("cnt"), F.sum("fare").alias("rev")).collect()
t_nc1 = time.perf_counter() - t0

spark.sparkContext.setJobDescription("addim 5b - nocache agg2")
t0 = time.perf_counter()
_ = joined.groupBy("district", "payment").agg(F.count("*").alias("cnt"), F.avg("distance_km").alias("avg_d")).collect()
t_nc2 = time.perf_counter() - t0

joined_cached = joined.cache()
spark.sparkContext.setJobDescription("addim 5b - cache agg1 (fill)")
t0 = time.perf_counter()
_ = joined_cached.groupBy("district", "day").agg(F.count("*").alias("cnt"), F.sum("fare").alias("rev")).collect()
t_c1 = time.perf_counter() - t0

spark.sparkContext.setJobDescription("addim 5b - cache agg2 (hit)")
t0 = time.perf_counter()
_ = joined_cached.groupBy("district", "payment").agg(F.count("*").alias("cnt"), F.avg("distance_km").alias("avg_d")).collect()
t_c2 = time.perf_counter() - t0
joined_cached.unpersist()

print("\n=== TAPŞIRIQ 5B: cache() MÜQAYİSƏSİ ===")
print(f"cache() OLMADAN -> Agg1: {t_nc1:.3f} s | Agg2: {t_nc2:.3f} s | Cəmi: {t_nc1 + t_nc2:.3f} s")
print(f"cache() İLƏ     -> Agg1: {t_c1:.3f} s | Agg2: {t_c2:.3f} s | Cəmi: {t_c1 + t_c2:.3f} s")

# --- TAPŞIRIQ 6: Data Lake (gün üzrə partitionlanmış Parquet + Partition Pruning) ---
lake_path = Path("data_lake/trips_by_day")
spark.sparkContext.setJobDescription("addim 6 - data lake write")
t0 = time.perf_counter()
(
    joined.select("trip_id", "pickup_ts", "pickup_zone", "district", "distance_km", "fare", "payment", "day")
    .repartition("day")
    .write.mode("overwrite")
    .partitionBy("day")
    .parquet(str(lake_path))
)
t_write = time.perf_counter() - t0

day_dirs = sorted([d for d in lake_path.iterdir() if d.is_dir() and d.name.startswith("day=")])
parquet_files = list(lake_path.rglob("*.parquet"))
total_mb = sum(f.stat().st_size for f in parquet_files) / (1024 * 1024)

print("\n=== TAPŞIRIQ 6: DATA LAKE YAZIŞI ===")
print(f"Yazış müddəti  : {t_write:.3f} s")
print(f"Qovluq sayı    : {len(day_dirs)} ({day_dirs[0].name} .. {day_dirs[-1].name})")
print(f"Parquet fayl   : {len(parquet_files)} (cəmi {total_mb:.1f} MB)")

spark.sparkContext.setJobDescription("addim 6 - partition pruning query")
lake_df = spark.read.parquet(str(lake_path))
one_day = lake_df.filter(F.col("day") == "2026-02-12").groupBy("district").agg(
    F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue")
)
t0 = time.perf_counter()
one_day_rows = one_day.orderBy(F.desc("revenue")).collect()
t_prune = time.perf_counter() - t0

print(f"\n=== PARTITION PRUNING PLANI (day = 2026-02-12, müddət={t_prune:.3f} s, rayon={len(one_day_rows)}) ===")
one_day.explain("formatted")

# --- DUCKDB ƏDALƏTLİ MÜQAYİSƏ ---
t0 = time.perf_counter()
con = duckdb.connect()
duck_res = con.execute("""
    SELECT
        z.district,
        CAST(t.pickup_ts AS DATE) AS day,
        COUNT(*) AS trip_count,
        ROUND(SUM(t.fare), 2) AS total_revenue,
        ROUND(AVG(t.distance_km), 3) AS avg_distance_km
    FROM read_parquet('trips_2026201221/*.parquet') t
    INNER JOIN read_csv_auto('zones_2026201221.csv') z
        ON t.pickup_zone = z.zone_id
    WHERE t.fare > 0 AND t.distance_km > 0
    GROUP BY z.district, CAST(t.pickup_ts AS DATE)
""").fetchall()
t_duck_join = time.perf_counter() - t0

t0 = time.perf_counter()
duck_skew = con.execute("""
    SELECT pickup_zone, COUNT(*), COUNT(DISTINCT trip_id), ROUND(SUM(fare), 2), ROUND(AVG(distance_km), 3)
    FROM read_parquet('trips_2026201221/*.parquet')
    WHERE fare > 0 AND distance_km > 0
    GROUP BY pickup_zone
""").fetchall()
t_duck_skew = time.perf_counter() - t0

t0 = time.perf_counter()
duck_prune = con.execute("""
    SELECT district, COUNT(*), ROUND(SUM(fare), 2)
    FROM read_parquet('data_lake/trips_by_day/day=*/part-*.parquet', hive_partitioning=true)
    WHERE day = DATE '2026-02-12'
    GROUP BY district
""").fetchall()
t_duck_prune = time.perf_counter() - t0
con.close()

print("\n=== DUCKDB vs SPARK MÜQAYİSƏSİ ===")
print(f"DuckDB (clean + join + rayon x gün) : {t_duck_join:.3f} s (qrup={len(duck_res)})")
print(f"DuckDB (zona skew + countDistinct)  : {t_duck_skew:.3f} s (zona={len(duck_skew)})")
print(f"DuckDB (1 gün partition pruning)    : {t_duck_prune:.3f} s (rayon={len(duck_prune)})")

spark.stop()
