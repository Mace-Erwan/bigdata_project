# Kubernetes manifests

| File | Role |
|---|---|
| `vscode-pyspark-values.yaml` | Helm values of the Onyxia `vscode-pyspark` service that ran the pipeline (`helm get values`), secrets redacted: resources, Kubernetes role, image. |
| `job-ingest-bronze.yaml` | Bronze ingestion Job: an init container (`curlimages/curl`) downloads the 8 raw CSV files and writes `MANIFEST.csv` (size, SHA-256, date) into an `emptyDir`; the `amazon/aws-cli` container uploads them to `s3://<bucket>/bronze/f1/`. Endpoint and bucket come from the ConfigMap `s3-config`, the temporary credentials from the Secret `s3-credentials`. |

The ConfigMap and the Secret are created and deleted by `src/00_ingest.sh` (credentials never written in the repository).
Unlike the S3 lab, the files are not shipped in a ConfigMap: `results.csv` (1.6 MB) exceeds the 1 MiB limit,
so the Job downloads them from the source, as a real ingestion would.

The Spark steps run in `local[*]` mode inside the `vscode-pyspark` service (Onyxia deploys it on the cluster with its
Helm chart), as in the Spark labs of the course.
