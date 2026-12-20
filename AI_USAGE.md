# Süni İntellekt İstifadə Qeydiyyatı (`AI_USAGE.md`)

- **Alət:** Google Gemini
- **İstifadə məqsədi və sahələri:**
  1. **Mühit quraşdırılması və xəta həlli:** WSL2 (Ubuntu) mühitində OpenJDK 17, PySpark `4.3.0`, DuckDB `2.0.1` quraşdırılması və Spark UI (`4040` portu) üçün IPv4 / `bindAddress=0.0.0.0` konfiqurasiyasının sazlanması.
  2. **Kod strukturu:** `src/step1_prep.py` – `src/step5_6_perf_datalake.py` skriptlərinin modul şəkildə yazılması (UDF-siz təmizləmə, Broadcast vs Non-Broadcast müqayisəsi, `pmod(trip_id, 16)` ilə 2 mərhələli salting, `shuffle.partitions` və `cache()` benchmark-ı, Parquet Data Lake və DuckDB müqayisəsi).
  3. **Sənədləşdirmə:** Lokal kompüterdə ölçülən real nəticələrin `REPORT.md` və `DECISIONS.md` formatında strukturlaşdırılması.
- **Yoxlama və fərdi icra:**
  - Bütün dataset `python3 gen_w5.py 2026201221` əmri ilə öz tələbə ID-m üçün generasiya edilib.
  - Bütün skriptlər öz kompüterimdə (20 CPU, 7.6 GiB RAM) icra olunub; bütün müddətlər, sətir sayları, `zone_id=75` (`56.29%`) skew payı, Spark UI ekran görüntüləri (`w5_2026201221`) və fiziki plan çıxışları birbaşa terminal və Spark UI nəticələrindən götürülüb.
  - Bütün kod hissələri (`BroadcastHashJoin` vs `SortMergeJoin`, 2 mərhələli salting, AQE, `cache()` overhead-i, Partition Pruning) şifahi müdafiədə izah və parametr dəyişikliyi etmək üçün tam mənimsənilib.
