# Evidence

Each screenshot must show the Onyxia namespace (`user-xxx`) **and** the date and time. Tip: run
`date; echo $KUBERNETES_NAMESPACE` in the terminal just before the command, and keep the clock of the OS visible.
All the scripts also print a header with the date, time and namespace.

| File | What it shows |
|---|---|
| `01_onyxia_service.png` | The `vscode-pyspark` service in Onyxia → My services |
| `02_ingest_job.png` | Output of `bash src/00_ingest.sh`: `kubectl` Job completed, download + upload logs, MANIFEST |
| `03_s3_bronze.png` | Onyxia file explorer (or `aws s3 ls`) on `bronze/f1/`: 8 CSV + MANIFEST |
| `04_silver_log.png` | Output of `01_bronze_to_silver.py`: quality issues with row counts |
| `05_spark_ui.png` | Spark UI (Jobs or SQL tab) during step 1 or 2 |
| `06_gold_log.png` | Output of `02_silver_to_gold.py`: star schema check + answer table |
| `07_s3_silver_gold.png` | Content of `silver/f1/` and `gold/f1/` in the bucket |
| `08_verify_log.png` | Output of `bash src/03_verify.sh`, ending with `ALL CHECKS PASSED` |
| `09_benchmark_log.png` | Output of `04_benchmark.py` |
| `benchmarks.json` | Raw measurements written by step 4 |
