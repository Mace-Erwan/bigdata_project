#!/usr/bin/env bash
# Run the whole pipeline and keep a timestamped log of every step (execution traces).
#   export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
#   bash src/run_all.sh
# Every step overwrites its outputs: after a failure, fix the cause and re-run this script,
# or re-run only the failed step (each step only reads the previous layer on S3).
set -euo pipefail
: "${LAB_BUCKET_NAME:?export LAB_BUCKET_NAME=\"\$KUBERNETES_NAMESPACE\"}"
# Spark reads the credentials from the AWS_* variables, which may be outdated: refresh them
# from the `default` profile configured with the Onyxia Data storage script.
eval "$(aws configure export-credentials --profile 'default' --format env)"
mkdir -p logs
STAMP=$(date +%Y%m%d_%H%M%S)

run() {
  local name=$1; shift
  echo ">>> ${name}"
  "$@" 2>&1 | tee "logs/${STAMP}_${name}.log"
}

run 00_ingest     bash src/00_ingest.sh
run 01_silver     spark-submit --driver-memory 512m src/01_bronze_to_silver.py
run 02_gold       spark-submit --driver-memory 512m src/02_silver_to_gold.py
run 03_verify     bash src/03_verify.sh
run 04_benchmark  spark-submit --driver-memory 512m --conf spark.ui.enabled=false src/04_benchmark.py

echo ">>> bucket content after the run"
aws s3 --profile 'default' ls "s3://${LAB_BUCKET_NAME}/" --recursive | grep -E ' (bronze|silver|gold)/f1/' \
  | tee "logs/${STAMP}_s3_listing.log"
