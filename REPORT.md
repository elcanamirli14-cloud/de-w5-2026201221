# Həftə 5 — Fərdi Hesabat: PySpark, Skew və Data Lake

- **Tələbə ID:** `2026201221` (`M2026201221`)
- **Qrup:** M656a
- **SparkSession adı:** `w5_2026201221` (`master="local[*]"`)
- **Mühit və avadanlıq:** WSL2 Ubuntu · **20 CPU nüvəsi** · **7.6 GiB RAM** (+ 2.0 GiB Swap) · OpenJDK 17 · PySpark `4.3.0` · DuckDB `2.0.1`

---

## 1. Hazırlıq və Dataset Xülasəsi

Fərdi data `python3 gen_w5.py 2026201221` əmri ilə yaradılıb (`trips_2026201221/` qovluğunda 3 aylıq Parquet faylı və `zones_2026201221.csv`).

| Göstərici | `trips_2026201221` | `zones_2026201221.csv` |
|---|---|---|
| Sətir sayı | **5,304,259** | **141** (`rayon_1` .. `rayon_12`) |
| Oxuma partition sayı (`rdd.getNumPartitions()`) | **18** | **1** |
| Sütun sayı | 6 | 2 |

**`trips` sxemi:**
- `trip_id: long`
- `pickup_ts: timestamp_ntz`
- `pickup_zone: long`
- `distance_km: double`
- `fare: double`
- `payment: string`

**`zones` sxemi:** `zone_id: integer`, `district: string`.

*(Sübut: `screenshots/01_prep_schema.png`)*

---

## 2. Təmizləmə (Python UDF olmadan)

Bütün yoxlamalar və transformasiyalar yalnız Spark-ın daxili (Catalyst/JVM) funksiyaları (`filter`, `lower`, `trim`, `to_date`) ilə icra olunub; Python UDF istifadə edilməyib.

| Problem | Tapılan say | Pay (%) | Seçilən qayda |
|---|---:|---:|---|
| Null dəyərlər (bütün sütunlarda) | 0 | 0.00% | Əlavə silmə tələb olunmadı |
| Etibarsız `fare <= 0` (mənfi ödəniş) | **10,644** | 0.201% | Sətirlər silindi (`fare > 0`) |
| Etibarsız `distance_km <= 0` | **5** | 0.0001% | Sətirlər silindi (`distance_km > 0`) |
| **Cəmi silinən etibarsız gediş** | **10,649** | **0.201%** | Təmizlənmiş qalıq: **5,293,610** sətir |
| Qeyri-standart `payment` (`'CARD '`) | **1,327,744** | 25.03% | `F.lower(F.trim(F.col("payment")))` ilə `"card"`-a standartlaşdırıldı |

Təmizləmədən sonra `payment` sütununda yalnız 3 təmiz kateqoriya qaldı: `card` (~50%), `cash` (~25%), `app` (~25%).

*(Sübut: `screenshots/02_cleaning.png`)*

---

## 3. Join, Aqreqasiya və Spark SQL (`rayon × gün`)

Təmizlənmiş gedişlər `zones` cədvəli (`141` sətir) ilə birləşdirilərək `district × day` üzrə gediş sayı (`trip_count`), ümumi gəlir (`total_revenue`) və orta məsafə (`avg_distance_km`) hesablandı. Eyni sorğu həm DataFrame API, həm də Spark SQL (`/*+ BROADCAST(z) */`) ilə icra edildi.

| Variant | Fiziki Join Tipi (`explain("formatted")`) | Müddət (s) | Qrup sayı | Nəticə eyniliyi |
|---|---|---:|---:|---|
| Broadcast Join (DataFrame API, soyuq oxuma) | `BroadcastHashJoin` (`BroadcastExchange`) | **4.122 s** | 1,008 | Referans |
| Broadcast Join (Spark SQL) | `BroadcastHashJoin` (`BroadcastExchange`) | **2.084 s** | 1,008 | `True` (100% eyni) |
| Non-Broadcast (`autoBroadcastJoinThreshold=-1`, AQE off) | `SortMergeJoin` (`Exchange` + `Sort`) | **7.145 s** | 1,008 | `True` (100% eyni) |

- **Sürətlənmə:** Broadcast DF variantı Non-Broadcast-dan **1.73×**, isinmiş Broadcast Spark SQL isə **3.43×** daha sürətlidir, çünki 5.29M sətirlik `trips` cədvəli shuffle olunmur — yalnız 141 sətirlik `zones` cədvəli yaddaşda broadcast edilir.
- **Lider gün:** `rayon_10`, `2026-02-12` — **42,491** gediş, **276,447.85** gəlir, **5.007 km** orta məsafə.

*(Sübut: `screenshots/03_join_sql.png`)*

---

## 4. Skew Analizi və 2 Mərhələli Salting

- **Skew yaradan zona:** **`zone_id = 75`** (`rayon_10`) — **`2,979,948`** gediş, yəni təmizlənmiş datanın **`56.29%`**-i tək bir açarda toplanıb.
- **Partition disbalansı (`repartition(16, "pickup_zone")` + `spark_partition_id()`):** `pid=9` təkbaşına **`3,129,162`** sətir, ən kiçik partition (`pid=13`) isə cəmi **`82,342`** sətir alıb (**38.0× fərq**).

Spark UI-da straggler task effektini aydın ölçmək üçün `groupBy("pickup_zone")` aqreqasiyasında `count(*)`, `countDistinct("trip_id")`, `sum("fare")` və `avg("distance_km")` hesablandı. Salting həllində `salt = pmod(trip_id, 16)` ilə 1-ci mərhələdə `(pickup_zone, salt)` üzrə yük 16 task-a bölündü, 2-ci mərhələdə `pickup_zone` üzrə çəkili orta (`sum(sum_dist) / sum(cnt)`) ilə birləşdirildi.

| Strategiya (`shuffle.partitions=16`) | 1-ci ölçmə (s) | 2-ci ölçmə (s) | Nəticə eyniliyi (`max_diff`) |
|---|---:|---:|---|
| Skew `groupBy` (AQE OFF) | **4.761 s** | 4.143 s | Referans |
| 2 mərhələli Salting (`SALT=16`, AQE OFF) | **3.472 s** (`1.37×` sürətli) | 4.041 s | `True` (`0.0000`) |
| Skew `groupBy` (AQE ON) | **2.752 s** | 2.554 s | `True` (`0.0000`) |

Spark UI **Stages → Summary Metrics** bölməsində AQE OFF zamanı 1 straggler task-ın 56%-lik yükü tək çəkdiyi, salting zamanı isə `Shuffle Read` yükünün 16 task arasında bərabər bölündüyü təsdiqləndi.

*(Sübut: `screenshots/04_spark_ui_jobs.png`, `screenshots/05_spark_ui_skew_stage.png`, `screenshots/06_spark_ui_salted_stage.png`)*

---

## 5. Performans Parametrləri (`shuffle.partitions` və `cache()`)

### 5A. `spark.sql.shuffle.partitions`: `200` vs `8` (AQE OFF)

| Parametr | İcra müddəti (s) | Çıxış partition sayı | Qrup sayı | Müqayisə |
|---|---:|---:|---:|---|
| `shuffle.partitions = 200` | **1.781 s** | 200 | 1,008 | Referans (çoxlu kiçik task scheduling overhead-i) |
| `shuffle.partitions = 8` | **0.781 s** | 8 | 1,008 | **2.28× daha sürətli** |

**Əsaslandırma:** `1,008` qrupluq aqreqasiya üçün standart `200` shuffle partition həddindən artıq çoxdur (~5 qrup/partition); əsas vaxt 200 task-ın planlaşdırılmasına gedir. `8` partition task overhead-ini kəskin azaldır.

### 5B. `cache()` ilə vs onsuz (eyni `joined` DataFrame-dən 2 aqreqasiya)

| Rejim | Aqreqasiya 1 (s) | Aqreqasiya 2 (s) | Cəmi (s) |
|---|---:|---:|---:|
| **`cache()` OLMADAN** | **0.536 s** | **0.825 s** | **1.361 s** |
| **`cache()` İLƏ** | **3.094 s** | **0.815 s** | **3.909 s** |

**Əsaslandırma:** 3 kompakt Parquet faylı OS page cache-dən **column pruning** ilə (yalnız sorğuya lazım olan 2–3 sütun oxunaraq) `0.5–0.8 s`-ə oxunur. `cache()` isə bütün 8 sütunun 5.29M sətrini JVM yaddaşında materializə etməyə **`3.094 s`** sərf edir və cəmi 2 sadə aqreqasiyada bu xərc geri qayıtmır (`cache()` yalnız ağır/bahalı transformasiyalar 3+ dəfə təkrar işlədiləndə səmərəlidir).

---

## 6. Data Lake, Partition Pruning və DuckDB Müqayisəsi

### 6A. Gün üzrə Partitionlanmış Parquet Data Lake
`joined` nəticəsi `.repartition("day").write.mode("overwrite").partitionBy("day").parquet("data_lake/trips_by_day")` ilə yazıldı:
- **Yazış müddəti:** `16.317 s`
- **Yaranan qovluq sayı:** **84** (`day=2026-01-01` .. `day=2026-03-28`, 3 ay × 28 gün)
- **Yaranan Parquet fayl sayı:** **84** (hər gün qovluğunda dəqiq **1 fayl**, cəmi **77.7 MB**, ortalama ~0.92 MB/fayl)

### 6B. Partition Pruning Sübutu (`day = '2026-02-12'`)
Tək bir günü filtrləyən sorğu **`0.260 s`** ərzində icra olundu (`12` rayon). `explain("formatted")` fiziki planında:
```text
PartitionFilters: [isnotnull(day#743), (day#743 = 2026-02-12)]
ReadSchema: struct<district:string,fare:double>
```
Spark bütün 84 günlük qovluğu yox, **yalnız `day=2026-02-12` qovluğunu** (1/84 hissə) və fayldan **yalnız `district` + `fare` sütunlarını** oxuyub.

### 6C. Bu data üçün Spark lazım idimi, yoxsa DuckDB kifayət edərdi?

| Sorğu | PySpark (`local[*]`) | DuckDB `2.0.1` | Sürət fərqi |
|---|---:|---:|---|
| Təmizləmə + Join + `rayon × gün` | `2.084 s` (SQL) / `4.122 s` (DF) | **0.214 s** | DuckDB **9.7× – 19.3×** sürətli |
| Zona skew + `countDistinct(trip_id)` | `2.554 s` (AQE) / `4.761 s` (AQE off) | **0.303 s** | DuckDB **8.4× – 15.7×** sürətli |
| 1 gün Partition Pruning (`2026-02-12`) | **0.260 s** (isti sessiya) | `0.410 s` (soyuq qlob skanı) | Açıq sessiyada Spark yaxın |

**Nəticə:** 5.3M sətir (~78 MB Parquet) və 20 nüvə / 7.6 GiB RAM olan tək maşın üçün **PySpark məcburi deyil — DuckDB kifayətdir və orta hesabla ~10× daha sürətlidir**, çünki C++ vektorlaşdırılmış mühərrikində JVM startı, Py4J körpüsü və shuffle serialization xərci yoxdur. PySpark yalnız data tək maşının RAM/disk həddini aşanda (yüzlərlə GB / TB) və çoxdüyünlü klaster paralelçiliyi lazım olanda zəruridir.

*(Sübut: `screenshots/07_perf_datalake_duckdb.png`)*

---

## 7. Maraqlı Məsləhətlər — Nə Öyrəndim?

1. **`df.explain("formatted")`:** Nömrələnmiş fiziki plan sayəsində `BroadcastHashJoin` vs `SortMergeJoin` fərqini, eləcə də `PartitionFilters` və `ReadSchema` pruning-ini bir baxışda təsdiqləməyi öyrəndim.
2. **`F.spark_partition_id()`:** Hash-partition zamanı `pid=9`-un `3,129,162`, `pid=13`-ün isə `82,342` sətir aldığını (38× disbalans) Spark UI-a baxmadan birbaşa rəqəmlə sübut etdim.
3. **`setJobDescription()`:** Spark UI-da 20+ job arasında `addim 4a / 4b / 4c` mərhələlərini dərhal ayırd edib müqayisəli stage analizi aparmağı asanlaşdırdı.
4. **AQE ON vs OFF (`spark.sql.adaptive.enabled`):** AQE-nin əlavə kod yazmadan skew-lu sorğunu `4.761 s`-dən `2.752 s`-ə endirdiyini gördüm.
5. **Ədalətli DuckDB müqayisəsi:** "Böyük data"-nın avadanlığa nisbi olduğunu — 5.3M sətrin müasir tək maşında DuckDB ilə `0.2–0.3 s`-də işləndiyini real ölçmə ilə təsdiqlədim.
6. **Maraqlı sual (16 nüvəli kompüterdə 1 task 30 s, qalan 15 task 1 s çəkirsə):** İş cəmi **30 saniyə** çəkir, çünki Spark-da bir stage içindəki **ən gec bitən (straggler)** task tamamlanmadan növbəti stage başlaya bilmir — qalan 15 nüvə 29 saniyə boş gözləyir.
