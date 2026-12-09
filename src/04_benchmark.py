"""Step 4 - Measurements used to justify the technical choices in the report.

  A. Storage: bronze CSV vs silver Parquet for the results table (bytes on S3)
  B. Read path: the same filter on bronze CSV vs silver Parquet (median of RUNS = 3 runs)
  C. Shuffle partitions: decade aggregation with 200 (Spark default) vs 8 partitions (same median)
  D. Parallelism of the session (partitions, cores)

Results are printed and written to evidence/benchmarks.json.
Run: spark-submit --driver-memory 512m --conf spark.ui.enabled=false src/04_benchmark.py
"""

import json
import os
import statistics
import time

from pyspark.sql import functions as F

from common import banner, bronze_path, get_spark, silver_path

RUNS = 3


def median_seconds(fn):
    fn()  # warm-up (JVM, S3 connections)
    times = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return round(statistics.median(times), 3)


def size_bytes(spark, path):
    hpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(hpath).getLength()


def main():
    banner("04_benchmark")
    spark = get_spark("f1-benchmark")
    out = {}

    out["A_storage_bytes_results"] = {
        "bronze_csv": size_bytes(spark, bronze_path("results")),
        "silver_parquet": size_bytes(spark, silver_path("results")),
    }

    def from_csv():
        df = spark.read.option("header", True).csv(bronze_path("results"))
        df.filter((F.col("positionOrder") == "1") & (F.col("grid") == "1")).count()

    def from_parquet():
        df = spark.read.parquet(silver_path("results"))
        df.filter((F.col("position_order") == 1) & (F.col("grid") == 1)).count()

    out["B_read_seconds_median"] = {"bronze_csv": median_seconds(from_csv),
                                    "silver_parquet": median_seconds(from_parquet)}

    def decade_query():
        r = spark.read.parquet(silver_path("results"))
        ra = spark.read.parquet(silver_path("races"))
        (r.filter("position_order = 1").join(ra, "race_id")
         .groupBy((F.floor(F.col("year") / 10) * 10).alias("decade"))
         .agg(F.avg((F.col("grid") == 1).cast("int"))).collect())

    shuffle = {}
    for n in ["200", "8"]:
        spark.conf.set("spark.sql.shuffle.partitions", n)
        spark.conf.set("spark.sql.adaptive.enabled", "false")  # isolate the effect of the setting
        shuffle[f"{n}_partitions"] = median_seconds(decade_query)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    out["C_decade_query_seconds_median"] = shuffle

    out["D_session"] = {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "results_csv_partitions": spark.read.option("header", True).csv(bronze_path("results")).rdd.getNumPartitions(),
        "results_parquet_partitions": spark.read.parquet(silver_path("results")).rdd.getNumPartitions(),
    }

    print(json.dumps(out, indent=2))
    os.makedirs("evidence", exist_ok=True)
    with open("evidence/benchmarks.json", "w") as f:
        json.dump(out, f, indent=2)
    print("saved evidence/benchmarks.json")
    spark.stop()


if __name__ == "__main__":
    main()
