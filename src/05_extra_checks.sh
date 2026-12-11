#!/usr/bin/env bash
# Step 5 - Extra checks with the DuckDB CLI, on the raw bronze CSV:
#   - is "grid slot 1" really the pole? (compared with qualifying position 1, from 1994)
#   - time of the decade query in DuckDB, to compare with Spark (step 6)
#   export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"; bash src/05_extra_checks.sh
set -euo pipefail
BASE="${BASE_PATH:-s3://${LAB_BUCKET_NAME:?export LAB_BUCKET_NAME=\"\$KUBERNETES_NAMESPACE\"}}"
echo "== 05_extra_checks | $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=${KUBERNETES_NAMESPACE:-local} | base=${BASE}"
sed "s|__BASE__|${BASE}|g" "$(dirname "$0")/05_extra_checks.sql" | duckdb -bail
