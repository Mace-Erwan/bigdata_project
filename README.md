# Is pole position more decisive than it used to be? A Formula 1 pipeline on Onyxia

**Authors:** MACÉ Erwan (GitHub: `e-mace-ece`, `Erwan-M`), AFFILE Corentin (`Exodbus`) · ECE ING4, Group 1

**Prerequisites:** an Onyxia `vscode-pyspark` service (default image: Spark 4.3.0, DuckDB CLI, AWS CLI, `kubectl`),
limits `cpu: 2000m`, `memory: 2000Mi` (3000Mi if the container is `OOMKilled`), the Kubernetes admin role, and the
`default` AWS profile (Onyxia → Data Storage → gear next to `default` → "AWS CLI / shared profile" → paste the script).

**Dataset:** Ergast F1 database (1950 to 2021-09-05), republished by TidyTuesday on 2021-09-07,
<https://github.com/rfordatascience/tidytuesday/tree/main/data/2021/2021-09-07>. License: Ergast data CC BY-NC-SA 3.0
(stricter of the two licenses cited by the dataset readme); TidyTuesday repository CC0. Downloaded on
2026-12-08 (Paris time) by the ingestion Job (SHA-256 in `bronze/f1/MANIFEST.csv`). Size: 8 CSV files, 2,556,504 bytes.

**Problem statement:** Overtaking is said to be harder in modern Formula 1, which would make the starting position
more decisive. We measure, per decade from 1950 to 2021, the share of Grands Prix won from grid slot 1. DuckDB recomputes
it from the raw files; official figures confirm it (M. Schumacher: 91 wins, 68 poles, 40 from pole).

**S3 paths:** raw `s3://user-e-mace-ece/bronze/f1/` (8 CSV + MANIFEST) · processed `s3://user-e-mace-ece/silver/f1/`
(Parquet + `_quality/`) and `s3://user-e-mace-ece/gold/f1/` (star schema; final dataset `pole_win_rate_by_decade/`).

## Reproduction

```bash
cd ~/work && git clone https://github.com/Mace-Erwan/bigdata_project.git && cd bigdata_project
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
aws s3 --profile default ls        # your bucket user-<username> must be listed
eval "$(aws configure export-credentials --profile default --format env)"   # AWS_* for Spark
bash src/run_all.sh                # steps 00 to 04 below, logs in logs/
```

Steps, each runnable alone (Spark ones with `spark-submit --driver-memory 512m`): `src/00_ingest.sh` (Kubernetes Job →
`bronze/`) · `src/01_bronze_to_silver.py` (→ `silver/` + quality report) · `src/02_silver_to_gold.py` (→ `gold/`) ·
`src/03_verify.sh` (DuckDB from bronze, exit 1 if a check fails) · `src/04_benchmark.py` (→ `evidence/benchmarks.json`).
Extra: `src/05_extra_checks.sh` (grid vs qualifying) · `src/06_extra_benchmark.py` (→ `evidence/benchmarks_extra.json`).

**Restart:** each step reads only the previous layer and overwrites its output, so rerun the failed step
(`00_ingest.sh` first deletes the old Job). On `ExpiredToken` or a DuckDB 403, rerun the Data Storage script and the `eval` line, recreate the DuckDB S3 secret (`s3_onyxia_connection`, or the one in `~/.duckdbrc`); on an S3A
`NullPointerException`, abort the multipart uploads left by a killed run (`aws s3api`).

**Evidence:** [`evidence/`](evidence/) · **Manifests:** [`k8s/`](k8s/) · **How we worked:** equal shares; commits pushed after the runs.
