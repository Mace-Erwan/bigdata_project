#!/usr/bin/env bash
# Step 3 - Independent verification with the DuckDB CLI (installed in the vscode-pyspark service).
#   export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
#   bash src/03_verify.sh
# For a local test without S3: BASE_PATH=/tmp/f1run bash src/03_verify.sh
set -euo pipefail
BASE="${BASE_PATH:-s3://${LAB_BUCKET_NAME:?export LAB_BUCKET_NAME=\"\$KUBERNETES_NAMESPACE\"}}"
echo "== 03_verify | $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=${KUBERNETES_NAMESPACE:-local} | base=${BASE}"
sed "s|__BASE__|${BASE}|g" "$(dirname "$0")/03_verify.sql" | duckdb -bail
