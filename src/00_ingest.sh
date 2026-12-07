#!/usr/bin/env bash
# Step 0 - Bronze ingestion with a Kubernetes Job (k8s/job-ingest-bronze.yaml).
# Run from the repository root, in the terminal of the vscode-pyspark service:
#   export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
#   bash src/00_ingest.sh
# Prerequisite: the `default` AWS profile is configured (Onyxia > My account > Data storage script).
set -euo pipefail
: "${LAB_BUCKET_NAME:?export LAB_BUCKET_NAME=\"\$KUBERNETES_NAMESPACE\"}"
echo "== 00_ingest | $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=${KUBERNETES_NAMESPACE} | bucket=${LAB_BUCKET_NAME}"

kubectl auth can-i create jobs
kubectl auth can-i create secrets

S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile 'default' || echo "https://$AWS_S3_ENDPOINT")

# Clean previous run (idempotent restart)
kubectl delete job f1-ingest-bronze --ignore-not-found
kubectl delete configmap s3-config --ignore-not-found
kubectl delete secret s3-credentials --ignore-not-found

kubectl create configmap s3-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile 'default' || echo us-east-1)" \
  --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME"

# Temporary credentials of the profile into a Secret, never printed
aws configure export-credentials --profile 'default' --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env
rm -f s3.env

kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl wait --for=condition=complete job/f1-ingest-bronze --timeout=300s
echo "== logs of the download init container"
kubectl logs job/f1-ingest-bronze -c download
echo "== logs of the upload container"
kubectl logs job/f1-ingest-bronze -c upload
kubectl get job f1-ingest-bronze -o wide

echo "== bronze layer content"
aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/bronze/f1/"

# The credentials must not stay in the cluster; the Job is kept 1 h for the evidence (ttl).
kubectl delete configmap s3-config
kubectl delete secret s3-credentials
