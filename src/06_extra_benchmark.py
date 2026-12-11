"""Step 6 - Extra measurements for the report (alternatives and the "100 times larger" question).

  A. Shuffle partitions again, 7 runs: min / median / max for 200 vs 8 partitions
  B. Spark time of the pole-win query on the raw CSV (compare with DuckDB, step 5)
  C. Star schema (fact + dim_race join) vs one wide table: bytes on S3 and query time
  D. Scale: results copied x1, x10, x100 (written as Parquet under scratch/), then the
     decade query and one quality count() timed on each

Results are printed and written to evidence/benchmarks_extra.json.
Run: spark-submit --driver-memory 512m --conf spark.ui.enabled=false src/06_extra_benchmark.py
"""

import json
import os
import statistics
import time

from pyspark.sql import functions as F

from common import banner, base_path, bronze_path, get_spark, gold_path, silver_path


def timed(fn, runs):
    fn()  # warm-up
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return {"min": round(min(times), 3), "median": round(statistics.median(times), 3),
            "max": round(max(times), 3), "runs": runs}


def size_bytes(spark, path, parquet_only=True):
    hpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    total = 0
    for st in fs.listStatus(hpath):
        name = st.getPath().getName()
        if not parquet_only or name.endswith(".parquet"):
            total += st.getLen()
    return total


def main():
    banner("06_extra_benchmark")
    spark = get_spark("f1-extra-benchmark")
    out = {}

    # A. partitions, 7 runs
    def decade_query():
        r = spark.read.parquet(silver_path("results"))
        ra = spark.read.parquet(silver_path("races"))
        (r.filter("position_order = 1").join(ra, "race_id")
         .groupBy((F.floor(F.col("year") / 10) * 10).alias("decade"))
         .agg(F.avg((F.col("grid") == 1).cast("int"))).collect())

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    part = {}
    for n in ["200", "8"]:
        spark.conf.set("spark.sql.shuffle.partitions", n)
        part[f"{n}_partitions"] = timed(decade_query, 7)
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    out["A_decade_query_seconds_200_vs_8"] = part

    # B. same query as DuckDB step 5, on the raw CSV
    def pole_from_csv():
        r = spark.read.option("header", True).csv(bronze_path("results"))
        ra = spark.read.option("header", True).csv(bronze_path("races"))
        w = (r.filter(F.col("positionOrder") == "1")
             .groupBy("raceId").agg(F.min(F.when(F.col("grid") != "0", F.col("grid").cast("int"))).alias("wg")))
        row = w.join(ra, "raceId").agg(F.count("*").alias("races"),
                                       F.sum((F.col("wg") == 1).cast("int")).alias("pole_wins")).collect()[0]
        return row
    row = pole_from_csv()
    out["B_spark_pole_query_on_csv"] = {"races": row["races"], "pole_wins": row["pole_wins"],
                                        "seconds": timed(pole_from_csv, 3)}

    # C. star schema vs one wide table
    fact = spark.read.parquet(gold_path("fact_race_results"))
    dims = {t: spark.read.parquet(gold_path(t)) for t in
            ["dim_race", "dim_driver", "dim_constructor", "dim_circuit", "dim_status"]}
    wide = (fact.join(dims["dim_race"], "race_key").join(dims["dim_driver"], "driver_key")
            .join(dims["dim_constructor"], "constructor_key").join(dims["dim_status"], "status_key")
            .drop("circuit_key"))
    wide_path = f"{base_path()}/scratch/f1/wide_results"
    wide.write.mode("overwrite").parquet(wide_path)

    star_bytes = size_bytes(spark, gold_path("fact_race_results")) + sum(
        size_bytes(spark, gold_path(t)) for t in dims)

    def star_query():
        (spark.read.parquet(gold_path("fact_race_results")).filter("is_winner")
         .join(spark.read.parquet(gold_path("dim_race")), "race_key")
         .groupBy("decade").agg(F.avg(F.col("started_from_pole").cast("int"))).collect())

    def wide_query():
        (spark.read.parquet(wide_path).filter("is_winner")
         .groupBy("decade").agg(F.avg(F.col("started_from_pole").cast("int"))).collect())

    out["C_star_vs_wide"] = {"star_bytes": star_bytes, "wide_bytes": size_bytes(spark, wide_path),
                             "star_query_seconds": timed(star_query, 5),
                             "wide_query_seconds": timed(wide_query, 5),
                             "wide_columns": len(wide.columns)}

    # D. scale x1, x10, x100
    results = spark.read.parquet(silver_path("results"))
    races = spark.read.parquet(silver_path("races"))
    scale = {}
    for k in [1, 10, 100]:
        path = f"{base_path()}/scratch/f1/results_x{k}"
        t0 = time.perf_counter()
        # copies as whole blocks, with distinct ids and times, so Parquet cannot just compress the repeats
        copies = (spark.range(k).withColumnRenamed("id", "copy").crossJoin(results)
                  .withColumn("result_id", F.col("result_id") + F.col("copy") * 1_000_000)
                  .withColumn("race_time_ms", F.col("race_time_ms") + F.col("copy"))
                  .withColumn("fastest_lap_time_ms", F.col("fastest_lap_time_ms") + F.col("copy")))
        copies.write.mode("overwrite").parquet(path)
        write_s = round(time.perf_counter() - t0, 3)
        df = spark.read.parquet(path)

        def q(df=df):
            (df.filter("position_order = 1").join(races, "race_id")
             .groupBy((F.floor(F.col("year") / 10) * 10).alias("decade"))
             .agg(F.avg((F.col("grid") == 1).cast("int"))).collect())

        def one_check(df=df):
            df.filter("grid = 0").count()

        scale[f"x{k}"] = {"rows": df.count(), "parquet_bytes": size_bytes(spark, path),
                          "write_seconds": write_s, "decade_query_seconds": timed(q, 3),
                          "one_quality_count_seconds": timed(one_check, 3)}
    out["D_scale"] = scale
    out["E_session"] = {"spark_version": spark.version, "master": spark.sparkContext.master,
                        "default_parallelism": spark.sparkContext.defaultParallelism}

    print(json.dumps(out, indent=2))
    os.makedirs("evidence", exist_ok=True)
    with open("evidence/benchmarks_extra.json", "w") as f:
        json.dump(out, f, indent=2)
    print("saved evidence/benchmarks_extra.json")
    spark.stop()


if __name__ == "__main__":
    main()
