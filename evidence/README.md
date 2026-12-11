# Evidence

Each screenshot must show the Onyxia namespace (`user-e-mace-ece`, or `user-c-affile-ece` for the `11*` rerun files) **and** the date and time. Tip: run
`date; echo $KUBERNETES_NAMESPACE` in the terminal just before the command, and keep the clock of the OS visible.
All the scripts also print a header with the date, time and namespace.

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
| `10_run_all.png` | Full rerun from a fresh clone of the repository with `bash src/run_all.sh` |
| `benchmarks.json` | Raw measurements written by step 4 |
| `11a_rerun_corentin_verify.png`, `11b_rerun_corentin_benchmark.png` | Full rerun from a fresh clone in a second namespace (`user-c-affile-ece`, Spark 4.1.1): `ALL CHECKS PASSED` and benchmark |
| `benchmarks_rerun_corentin.json` | Raw measurements of the rerun (Parquet size includes the 11.8 KB `_SUCCESS` file) |
