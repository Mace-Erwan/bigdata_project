# Evidence

The screenshots were taken from 2026-12-08 to 2026-12-11 (07 and 08a-b retaken on 11 Dec). Each shows the date and
time (terminal headers in UTC or CET as printed, S3 listings in the terminal's time zone, Windows clock in Paris time) and the Onyxia
namespace (`user-e-mace-ece`, or `user-c-affile-ece` for the `11*`, `12*` and `13*` files).
Git accounts: `Exodbus` = Corentin AFFILE; `e-mace-ece` and `Erwan-M` = Erwan MACÉ. The rerun 11a-b in Corentin's namespace checks that the pipeline does not
depend on one workspace; it needed a 3000Mi limit (`OOMKilled` at 2000Mi) and the cleanup of multipart uploads left
on S3 by the killed runs.

| File | What it shows |
|---|---|
| `01_onyxia_service.png` | The `vscode-pyspark` service in Onyxia → My services, with the resource quota |
| `02a_ingest_job.png`, `02b_ingest_job.png` | Output of `bash src/00_ingest.sh`: Job completed, MANIFEST (2,556,504 bytes), upload logs, `bronze/f1/` content |
| `03_s3_bronze.png` | `aws s3 ls` on `bronze/f1/`: 8 CSV + MANIFEST |
| `04a_silver_log.png`, `04b_silver_log.png` | Output of `01_bronze_to_silver.py`: quality issues with row counts, silver tables written |
| `05a_spark_ui_silver.png`, `05b_spark_ui_gold.png` | Spark UI (Jobs tab) of the silver and gold applications |
| `06_gold_log.png` | Output of `02_silver_to_gold.py`: star schema check + answer table |
| `07_s3_silver_gold.png` | Recursive listing of `bronze/f1/`, `silver/f1/` and `gold/f1/` in the bucket: every file with its size and date |
| `08a_verify_log.png`, `08b_verify_log.png` | Output of `bash src/03_verify.sh` (log of the `run_all.sh` rerun of 2026-12-10), ending with `ALL CHECKS PASSED` |
| `09_benchmark_log.png` | Output of `04_benchmark.py` |
| `10_run_all.png` | Later full rerun (10 Dec) from a clone of the repository with `bash src/run_all.sh`; its benchmark (4.883 s → 1.35 s) was not committed |
| `benchmarks.json` | Raw measurements of the 8 Dec run (screenshot 09), used in the report |
| `11a_rerun_corentin_verify.png`, `11b_rerun_corentin_benchmark.png` | Full rerun by Corentin in a second namespace (`user-c-affile-ece`, Spark 4.1.1, 8 Dec), from a clone of the repository completed with the scripts not yet pushed: `ALL CHECKS PASSED` and benchmark |
| `benchmarks_rerun_corentin.json` | Raw measurements of the rerun (Parquet size includes the 11.8 KB `_SUCCESS` file) |
| `12_extra_checks.png` | Output of `bash src/05_extra_checks.sh` (11 Dec, `user-c-affile-ece`): grid slot 1 vs qualifying P1 (6 of 417 races differ), DuckDB time of the pole query on the raw CSV |
| `13a_extra_benchmark.png` | Output of `06_extra_benchmark.py` (11 Dec, `user-c-affile-ece`): 200 vs 8 partitions over 7 runs, Spark time of the same pole query, star vs wide table |
| `13b_extra_benchmark.png` | Scale test ×1/×10/×100 and Spark session of the same run, read back from `benchmarks_extra.json` (date and namespace on top) |
| `benchmarks_extra.json` | Raw measurements of screenshots 13a-b (min, median, max) |
