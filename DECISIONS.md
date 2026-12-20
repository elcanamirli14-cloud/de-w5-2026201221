# Qərar Jurnalı (`DECISIONS.md`) — Həftə 5 (`2026201221`)

## Qərar 1: `spark.sql.shuffle.partitions` dəyəri
- **Seçim:** Lokal rejimdə analitik aqreqasiyalar üçün `spark.sql.shuffle.partitions = 8` (skew/salting təcrübəsində `16`) təyin edildi.
- **Rədd edilən alternativ:** Spark-ın standart `200` dəyərini saxlamaq.
- **Səbəb:** Ölçmələr göstərdi ki, `1,008` qrupluq (`12 rayon × 84 gün`) aqreqasiyada `200` partition `1.781 s`, `8` partition isə `0.781 s` çəkir (**2.28× sürətlənmə**). 200 partition bu həcmdə çoxlu kiçik task və artıq planlaşdırma (scheduling) yükü yaradır.

## Qərar 2: Join strategiyası (`trips × zones`)
- **Seçim:** `F.broadcast(zones)` (SQL-də `/*+ BROADCAST(z) */`) ilə `BroadcastHashJoin`.
- **Rədd edilən alternativ:** Broadcast olmadan `SortMergeJoin` (`autoBroadcastJoinThreshold = -1`).
- **Səbəb:** `zones_2026201221.csv` cəmi `141` sətirdir (< 5 KB), `trips` isə `5.29M` sətirdir. `SortMergeJoin` 5.29M sətiri `pickup_zone` üzrə shuffle və sort etməyə məcbur olur (`7.145 s`) və 56.29%-lik `zone_id=75` skew-u straggler yaradır. `BroadcastHashJoin` shuffle-ı tam aradan qaldırır (`2.084 s` SQL / `4.122 s` soyuq DF).

## Qərar 3: Data Lake partition açarı və fayl sayı nəzarəti
- **Seçim:** `day` (`YYYY-MM-DD`) sütunu üzrə `partitionBy("day")`, yazışdan əvvəl `.repartition("day")` ilə.
- **Rədd edilən alternativlər:**
  1. `pickup_zone` üzrə partitionlama — `zone_id=75` datanın 56.29%-ni tək qovluğa yığaraq kəskin fayl disbalansı yaradardı; həmçinin analitik sorğular əsasən gün/tarix aralığına görə filtr edir.
  2. `.repartition("day")` olmadan birbaşa `partitionBy("day")` yazmaq — 18 oxuma partition-u × 84 gün = yüzlərlə xırda Parquet faylı (*small files problem*) yaradardı.
- **Səbəb:** `day` açarı + `.repartition("day")` nəticəsində dəqiq **84 qovluq** və **84 fayl** (hər günə 1 fayl, cəmi `77.7 MB`) yarandı, 1 günlük sorğuda isə `PartitionFilters: [day = 2026-02-12]` ilə **0.260 s** ərzində partition pruning işlədi.

## Qərar 4: `cache()` istifadəsi
- **Seçim:** Yalnız 2 yüngül aqreqasiya icra olunan axında `joined` DataFrame-i `cache()` etməmək.
- **Rədd edilən alternativ:** Hər təkrar istifadə edilən DataFrame-i dərhal `cache()` etmək.
- **Səbəb:** Real ölçmədə `cache()` olmadan 2 aqreqasiya cəmi **`1.361 s`** (`0.536 + 0.825`), `cache()` ilə isə **`3.909 s`** (`3.094 + 0.815`) çəkdi. Parquet fayllarının OS page cache-dən column pruning ilə təkrar oxunması 5.29M × 8 sütunun JVM-də materializə edilməsindən qat-qat ucuzdur.

## Qərar 5: Skew həlli (Salting açarı)
- **Seçim:** `salt = pmod(trip_id, 16)` ilə 2 mərhələli aqreqasiya (deterministik, təkrarolunan və `countDistinct("trip_id")` üçün tam düzgün).
- **Rədd edilən alternativ:** Təsadüfi `rand()` ilə duzlama.
- **Səbəb:** `rand()` ilə eyni `trip_id` fərqli salt qruplarına düşə bilər. `pmod(trip_id, 16)` eyni `trip_id`-ni həmişə eyni salt qrupuna yönəldir, buna görə 2-ci mərhələdə `sum(uniq_cnt)` tam dəqiq nəticə (`max_diff = 0.0000`) verir.
