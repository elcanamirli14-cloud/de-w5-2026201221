# Həftə 5 — PySpark, Skew və Data Lake (`2026201221`)

AzTU · Magistratura · Python ilə Data Mühəndisliyi (Qrup M656a)

## Repozitoriya Strukturu
- `gen_w5.py` — Fərdi dataset generatoru (`python3 gen_w5.py 2026201221`, data faylları `.gitignore` ilə kənarda saxlanılıb)
- `src/step1_prep.py` — `w5_2026201221` sessiyası, sətir sayı, partition sayı və sxem
- `src/step2_clean.py` — Python UDF-siz anomaliya aşkarlanması və təmizləmə
- `src/step3_join_sql.py` — Broadcast vs Non-Broadcast join, Spark SQL və `explain("formatted")`
- `src/step4_skew_salting.py` — Hot zone (`zone_id=75`, `56.29%`) skew analizi, `spark_partition_id()`, AQE ON/OFF və 2 mərhələli salting
- `src/step5_6_perf_datalake.py` — `shuffle.partitions` (`200` vs `8`), `cache()`, gün üzrə partitionlanmış Parquet Data Lake, Partition Pruning və DuckDB müqayisəsi
- `REPORT.md` — Bütün ölçmələr, fiziki plan sübutları və DuckDB nəticəsi
- `DECISIONS.md` — 5 mühəndislik qərarı və rədd edilən alternativlər
- `AI_USAGE.md` — AI istifadə şəffaflığı
- `screenshots/` — Terminal (`whoami`/`date`) və Spark UI (`w5_2026201221`) sübutları
