"""Shared helpers: Spark session, storage paths and logging.

Layout in the Onyxia bucket (same prefixes as the course labs):

    s3a://<bucket>/bronze/f1/<table>.csv        raw files, untouched (+ MANIFEST.csv)
    s3a://<bucket>/silver/f1/<table>/           cleaned and typed Parquet
    s3a://<bucket>/silver/f1/_quality/          data quality report (rows affected per issue)
    s3a://<bucket>/gold/f1/<table>/             star schema + answer tables

The bucket defaults to $KUBERNETES_NAMESPACE (Onyxia: bucket name = namespace = user-<username>).
Set BASE_PATH to a local folder (e.g. BASE_PATH=/tmp/f1run) to test without S3.
"""

import json
import os
import sys
from datetime import datetime, timezone

TABLES = ["results", "races", "drivers", "constructors", "status", "circuits", "qualifying", "pit_stops"]


def bucket() -> str:
    b = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not b:
        sys.exit("No bucket: export LAB_BUCKET_NAME=\"$KUBERNETES_NAMESPACE\" (or BASE_PATH for a local run)")
    return b


def base_path() -> str:
    explicit = os.environ.get("BASE_PATH")
    return explicit.rstrip("/") if explicit else f"s3a://{bucket()}"


def is_s3() -> bool:
    return base_path().startswith("s3a://")


def bronze_path(table: str) -> str:
    return f"{base_path()}/bronze/f1/{table}.csv"


def silver_path(table: str) -> str:
    return f"{base_path()}/silver/f1/{table}"


def gold_path(table: str) -> str:
    return f"{base_path()}/gold/f1/{table}"


def quality_path() -> str:
    return f"{base_path()}/silver/f1/_quality"


def get_spark(app_name: str):
    """SparkSession configured like the course lab (07, bronze to silver).

    local[*] mode inside the vscode-pyspark service; S3A with the temporary STS
    credentials of Onyxia, which require the TemporaryAWSCredentialsProvider.
    """
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        # 2.5 MB of data: 200 shuffle partitions (default) would mean 200 near-empty tasks.
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    if is_s3():
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def banner(title: str) -> None:
    """Timestamped header with the namespace: makes every log usable as evidence."""
    now = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local")
    print("=" * 78)
    print(f"{title} | {now} | namespace={ns} | base={base_path()}")
    print("=" * 78, flush=True)


def to_json(obj) -> str:
    return json.dumps(obj, indent=2, ensure_ascii=False, default=str)
