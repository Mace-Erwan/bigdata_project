# Is pole position more decisive than it used to be? A Formula 1 pipeline on Onyxia

**Authors:** MACÉ Erwan, AFFILE Corentin (ECE ING4, Group 1)

**Prerequisites:** an Onyxia `vscode-pyspark` service (image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`,
limits `cpu: 2000m`, `memory: 2500Mi`, as in the Spark lab) with the Kubernetes admin role, which provides Spark,
the DuckDB CLI, the AWS CLI and `kubectl`. The `default` AWS profile must be configured (Onyxia → My account →
Data storage → copy the script into the terminal). No other dependency.

**Dataset:** Ergast Formula 1 database (1950 to 2021-09-05) republished by TidyTuesday on 2021-09-07,
<https://github.com/rfordatascience/tidytuesday/tree/main/data/2021/2021-09-07>.
License: Ergast data CC BY-NC-SA 3.0 (attribution, non-commercial); TidyTuesday repository CC0.
Downloaded on `<YYYY-MM-DD>` by the ingestion Job (`bronze/f1/MANIFEST.csv`: size and SHA-256 of each file).
Size: 8 CSV files, 2,556,504 bytes: results, races, drivers, constructors, status, circuits, qualifying, pit_stops.

**Problem statement:** Overtaking is said to have become harder in modern Formula 1, which would make the starting
position more decisive. We measure, per decade from 1950 to 2021, the share of Grands Prix won from grid slot 1.
The result is recomputed independently with DuckDB from the raw files and checked against official figures
(Michael Schumacher: 91 wins, 68 poles, 40 wins from pole).

**S3 paths** (bucket `$KUBERNETES_NAMESPACE` = `<user-xxx>`):

| Layer | Prefix | Content |
|---|---|---|
| Bronze (raw) | `s3://<user-xxx>/bronze/f1/` | 8 CSV, untouched + `MANIFEST.csv` |
| Silver | `s3://<user-xxx>/silver/f1/` | 8 cleaned Parquet tables + `_quality/` report |
| Gold | `s3://<user-xxx>/gold/f1/` | star schema (`fact_race_results`, `dim_*`) + answer tables |

Final dataset answering the question: `gold/f1/pole_win_rate_by_decade/`.

## Reproduction

In the terminal of the `vscode-pyspark` service:

```bash
cd /home/onyxia/work && git clone https://github.com/Mace-Erwan/bigdata_project.git && cd bigdata_project
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
aws s3 --profile 'default' ls                 # the bucket user-xxx must be listed
eval "$(aws configure export-credentials --profile 'default' --format env)"   # fresh AWS_* for Spark
bash src/run_all.sh                           # steps 00 to 04, logs in logs/
```

| Step | Command | Engine | Output |
|---|---|---|---|
| 0. Ingest | `bash src/00_ingest.sh` | Kubernetes Job (`k8s/job-ingest-bronze.yaml`) | `bronze/f1/` |
| 1. Clean | `spark-submit src/01_bronze_to_silver.py` | Spark DataFrame, `local[*]` | `silver/f1/`, quality report |
| 2. Model | `spark-submit src/02_silver_to_gold.py` | Spark | `gold/f1/` star schema + answers |
| 3. Verify | `bash src/03_verify.sh` | DuckDB CLI, from bronze | fails (exit 1) if a check fails |
| 4. Measure | `spark-submit src/04_benchmark.py` | Spark | `evidence/benchmarks.json` |

**Restart:** every step overwrites its outputs and only reads the previous layer, so a failed step is simply re-run.
`00_ingest.sh` deletes the previous Job, ConfigMap and Secret before recreating them.
Onyxia credentials are temporary: on `ExpiredToken` / `InvalidAccessKeyId`, re-run the Data storage script of
Onyxia, then recreate the DuckDB secret as in the DuckDB lab (`DROP PERSISTENT SECRET s3_onyxia_connection ...`).

**Local test without S3:** copy the CSV files to `/tmp/f1run/bronze/f1/`, `export BASE_PATH=/tmp/f1run`, run steps 1 to 4.

**Evidence:** numbered screenshots in [`evidence/`](evidence/). **Kubernetes manifests:** [`k8s/`](k8s/).
