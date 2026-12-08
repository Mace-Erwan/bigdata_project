"""Step 1 - Bronze -> Silver.

Reads the raw CSV files from S3, measures every data quality issue (number of rows
affected), applies the cleaning rules and writes typed Parquet tables.

Cleaning rules (all documented in the quality report written to silver/f1/_quality):
  * the literal string "\\N" (Ergast null marker) and empty strings become NULL
  * every column is cast to its target type; values that fail the cast are counted
  * results.grid = 0 means "started from the pit lane / no grid slot": kept, flagged
    with pit_lane_start = true and grid_position = NULL
  * shared drives of the 1950s (same driver twice in one race) are kept and flagged
  * lap times "m:ss.sss" are converted to milliseconds
  * pit stop durations are taken from the exact `milliseconds` column, because the
    text `duration` column switches to "m:ss.sss" for stops longer than 60 s
  * races without any result (calendar entries after the snapshot) are flagged
  * exact duplicate rows are removed and orphan foreign keys are counted then dropped

Run:  spark-submit --driver-memory 512m src/01_bronze_to_silver.py
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import TABLES, banner, get_spark, quality_path, bronze_path, silver_path, to_json

NULL_MARKERS = ["\\N", ""]
issues = []  # rows of the quality report


def log_issue(table, issue, column, rows, total, treatment, example=None):
    issues.append(
        {
            "table": table,
            "issue": issue,
            "column": column,
            "rows_affected": int(rows),
            "rows_total": int(total),
            "pct": round(100.0 * rows / total, 2) if total else 0.0,
            "treatment": treatment,
            "example": example,
        }
    )
    print(f"  [{table}] {issue} ({column}): {rows}/{total} rows -> {treatment}")


def read_raw(spark, table) -> DataFrame:
    # Everything is read as text first, so that no value is silently turned into NULL
    # by schema inference: we want to count the problems before fixing them.
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", "UTF-8")
        .option("multiLine", False)
        .csv(bronze_path(table))
    )


def normalize_nulls(df: DataFrame, table: str) -> DataFrame:
    total = df.count()
    for c in df.columns:
        n = df.filter(F.col(c) == "\\N").count()
        if n:
            log_issue(table, "missing value encoded as the string \\N", c, n, total, "converted to NULL")
        # Spark's CSV reader already turns empty fields into NULL: count them separately.
        n = df.filter(F.col(c).isNull() | (F.trim(F.col(c)) == "")).count()
        if n:
            log_issue(table, "missing value encoded as an empty field", c, n, total, "kept as NULL")
        df = df.withColumn(c, F.when(F.col(c).isin(NULL_MARKERS) | (F.trim(F.col(c)) == ""), None)
                           .otherwise(F.col(c)))
    return df


def cast_checked(df: DataFrame, table: str, casts: dict) -> DataFrame:
    """Cast columns and count values that were present but could not be cast."""
    total = df.count()
    for c, typ in casts.items():
        # try_cast: NULL on failure, also under ANSI mode (default since Spark 4)
        casted = F.expr(f"try_cast(`{c}` AS {typ})")
        bad = df.filter(F.col(c).isNotNull() & casted.isNull())
        n = bad.count()
        if n:
            ex = bad.select(c).first()[0]
            log_issue(table, f"value not castable to {typ}", c, n, total, "set to NULL", ex)
        df = df.withColumn(c, casted)
    return df


def drop_exact_duplicates(df: DataFrame, table: str) -> DataFrame:
    total = df.count()
    dedup = df.dropDuplicates()
    n = total - dedup.count()
    log_issue(table, "exact duplicate rows", "*", n, total, "removed" if n else "none found")
    return dedup


def lap_time_to_ms(col):
    """'1:27.452' -> 87452 ; '59.123' -> 59123 ; anything else -> NULL."""
    parts = F.split(col, ":")
    return (
        F.when(col.rlike(r"^\d+:\d{1,2}\.\d+$"),
               (parts.getItem(0).cast("int") * 60 + parts.getItem(1).cast("double")) * 1000)
        .when(col.rlike(r"^\d{1,2}\.\d+$"), col.cast("double") * 1000)
        .cast("long")
    )


def write(df: DataFrame, table: str, partition_by=None):
    w = df.write.mode("overwrite")
    if partition_by:
        w = w.partitionBy(partition_by)
    w.parquet(silver_path(table))
    print(f"  -> wrote {silver_path(table)} ({df.count()} rows)")


def main():
    banner("01_bronze_to_silver")
    spark = get_spark("f1-bronze-to-silver")
    raw = {t: read_raw(spark, t) for t in TABLES}
    for t, df in raw.items():
        print(f"bronze {t}: {df.count()} rows, {len(df.columns)} columns")

    # ---------------- races ----------------
    t = "races"
    races = drop_exact_duplicates(normalize_nulls(raw[t], t), t)
    races = cast_checked(races, t, {"raceId": "int", "year": "int", "round": "int",
                                    "circuitId": "int", "date": "date"})
    races = races.select(
        F.col("raceId").alias("race_id"), "year", "round", F.col("circuitId").alias("circuit_id"),
        F.col("name").alias("race_name"), F.col("date").alias("race_date"),
        F.col("time").alias("race_time_utc"), F.col("url").alias("race_url"),
    )

    # ---------------- results ----------------
    t = "results"
    res = drop_exact_duplicates(normalize_nulls(raw[t], t), t)
    total = res.count()
    res = cast_checked(res, t, {
        "resultId": "int", "raceId": "int", "driverId": "int", "constructorId": "int",
        "number": "int", "grid": "int", "position": "int", "positionOrder": "int",
        "points": "double", "laps": "int", "milliseconds": "long", "fastestLap": "int",
        "rank": "int", "fastestLapSpeed": "double", "statusId": "int",
    })
    n = res.filter(F.col("grid") == 0).count()
    log_issue(t, "grid = 0 (pit-lane start or no grid slot recorded)", "grid", n, total,
              "pit_lane_start=true, grid_position=NULL, excluded from pole statistics")
    n = res.filter(F.col("points") != F.floor("points")).count()
    log_issue(t, "fractional points (half points, shared drives)", "points", n, total,
              "kept as double, never cast to integer")
    n = res.filter(~F.col("positionText").rlike(r"^\d+$")).count()
    ex = [r[0] for r in res.filter(~F.col("positionText").rlike(r"^\d+$"))
          .groupBy("positionText").count().orderBy(F.desc("count")).collect()]
    log_issue(t, "non-numeric positionText (R=retired, D=disqualified, ...)", "positionText",
              n, total, "kept as finish_code, finish_position stays NULL", ",".join(ex))
    w = Window.partitionBy("raceId", "driverId")
    res = res.withColumn("rows_for_driver_in_race", F.count("*").over(w))
    n = res.filter(F.col("rows_for_driver_in_race") > 1).count()
    keys = res.filter(F.col("rows_for_driver_in_race") > 1).select("raceId", "driverId").distinct().count()
    log_issue(t, f"same driver twice in one race (shared drives, {keys} driver-race pairs)",
              "raceId,driverId", n, total, "kept (both cars are real entries), flagged is_shared_drive")
    results = res.select(
        F.col("resultId").alias("result_id"), F.col("raceId").alias("race_id"),
        F.col("driverId").alias("driver_id"), F.col("constructorId").alias("constructor_id"),
        F.col("number").alias("car_number"),
        "grid",
        F.when(F.col("grid") > 0, F.col("grid")).alias("grid_position"),
        (F.col("grid") == 0).alias("pit_lane_start"),
        F.col("position").alias("finish_position"),
        F.col("positionText").alias("finish_code"),
        F.col("positionOrder").alias("position_order"),
        "points", "laps",
        F.col("milliseconds").alias("race_time_ms"),
        F.col("fastestLap").alias("fastest_lap"),
        F.col("rank").alias("fastest_lap_rank"),
        lap_time_to_ms(F.col("fastestLapTime")).alias("fastest_lap_time_ms"),
        F.col("fastestLapSpeed").alias("fastest_lap_speed_kph"),
        F.col("statusId").alias("status_id"),
        (F.col("rows_for_driver_in_race") > 1).alias("is_shared_drive"),
    )

    # Races in the calendar but without any result (after the 2021-09-05 snapshot)
    raced = results.select("race_id").distinct()
    no_res = races.join(raced, "race_id", "left_anti")
    n = no_res.count()
    log_issue("races", "race without any result (scheduled after the snapshot)", "race_id",
              n, races.count(), "has_results=false, excluded from analyses",
              ",".join(r[0] for r in no_res.select("race_name").limit(3).collect()))
    races = races.join(raced.withColumn("has_results", F.lit(True)), "race_id", "left") \
                 .fillna({"has_results": False})

    # ---------------- drivers ----------------
    t = "drivers"
    drivers = drop_exact_duplicates(normalize_nulls(raw[t], t), t)
    drivers = cast_checked(drivers, t, {"driverId": "int", "number": "int", "dob": "date"})
    shared = drivers.groupBy("surname").agg(F.countDistinct("driverId").alias("n")).filter("n > 1")
    n_names = shared.count()
    n = drivers.join(shared.select("surname"), "surname", "left_semi").count()
    log_issue(t, f"driver sharing a surname with another driver ({n_names} surnames, e.g. Michael & Ralf Schumacher)",
              "surname", n, drivers.count(), "always join and aggregate on driver_id, never on the name")
    drivers = drivers.select(
        F.col("driverId").alias("driver_id"), F.col("driverRef").alias("driver_ref"),
        F.col("number").alias("permanent_number"), F.col("code").alias("driver_code"),
        "forename", "surname", F.concat_ws(" ", "forename", "surname").alias("driver_name"),
        F.col("dob").alias("date_of_birth"), "nationality",
    )

    # ---------------- constructors / status / circuits ----------------
    t = "constructors"
    constructors = cast_checked(drop_exact_duplicates(normalize_nulls(raw[t], t), t), t,
                                {"constructorId": "int"}).select(
        F.col("constructorId").alias("constructor_id"), F.col("constructorRef").alias("constructor_ref"),
        F.col("name").alias("constructor_name"), F.col("nationality").alias("constructor_nationality"))
    t = "status"
    status = cast_checked(drop_exact_duplicates(normalize_nulls(raw[t], t), t), t,
                          {"statusId": "int"}).select(F.col("statusId").alias("status_id"), "status")
    t = "circuits"
    circuits = cast_checked(drop_exact_duplicates(normalize_nulls(raw[t], t), t), t,
                            {"circuitId": "int", "lat": "double", "lng": "double", "alt": "int"}).select(
        F.col("circuitId").alias("circuit_id"), F.col("circuitRef").alias("circuit_ref"),
        F.col("name").alias("circuit_name"), "location", "country", "lat", "lng",
        F.col("alt").alias("altitude_m"))

    # ---------------- qualifying ----------------
    t = "qualifying"
    q = drop_exact_duplicates(normalize_nulls(raw[t], t), t)
    total = q.count()
    q = cast_checked(q, t, {"qualifyId": "int", "raceId": "int", "driverId": "int",
                            "constructorId": "int", "number": "int", "position": "int"})
    for c in ["q1", "q2", "q3"]:
        n = q.filter(F.col(c).isNotNull() & lap_time_to_ms(F.col(c)).isNull()).count()
        if n:
            log_issue(t, "lap time text not parsable", c, n, total, "set to NULL")
    qualifying = q.select(
        F.col("qualifyId").alias("qualify_id"), F.col("raceId").alias("race_id"),
        F.col("driverId").alias("driver_id"), F.col("constructorId").alias("constructor_id"),
        F.col("position").alias("qualifying_position"),
        lap_time_to_ms(F.col("q1")).alias("q1_ms"), lap_time_to_ms(F.col("q2")).alias("q2_ms"),
        lap_time_to_ms(F.col("q3")).alias("q3_ms"))

    # ---------------- pit stops ----------------
    t = "pit_stops"
    p = drop_exact_duplicates(normalize_nulls(raw[t], t), t)
    total = p.count()
    n = p.filter(F.col("duration").contains(":")).count()
    ex = p.filter(F.col("duration").contains(":")).select("duration").first()
    log_issue(t, "duration switches to 'm:ss.sss' text above 60 s (red flags, repairs)", "duration",
              n, total, "duration_s recomputed from the exact milliseconds column; flagged long_stop",
              ex[0] if ex else None)
    p = cast_checked(p, t, {"raceId": "int", "driverId": "int", "stop": "int", "lap": "int",
                            "milliseconds": "long"})
    pit_stops = p.select(
        F.col("raceId").alias("race_id"), F.col("driverId").alias("driver_id"), "stop", "lap",
        F.col("time").alias("time_of_day"),
        (F.col("milliseconds") / 1000.0).alias("duration_s"),
        (F.col("milliseconds") > 60000).alias("long_stop"))

    # ---------------- referential integrity ----------------
    def check_fk(child, child_name, key, parent, parent_name):
        orphans = child.join(parent.select(key), key, "left_anti")
        n = orphans.count()
        log_issue(child_name, f"orphan {key} (no match in {parent_name})", key, n, child.count(),
                  "rows dropped" if n else "none found")
        return child.join(parent.select(key), key, "left_semi") if n else child

    results = check_fk(results, "results", "race_id", races, "races")
    results = check_fk(results, "results", "driver_id", drivers, "drivers")
    results = check_fk(results, "results", "constructor_id", constructors, "constructors")
    results = check_fk(results, "results", "status_id", status, "status")
    races = check_fk(races, "races", "circuit_id", circuits, "circuits")
    qualifying = check_fk(qualifying, "qualifying", "race_id", races, "races")
    qualifying = check_fk(qualifying, "qualifying", "driver_id", drivers, "drivers")
    pit_stops = check_fk(pit_stops, "pit_stops", "race_id", races, "races")
    pit_stops = check_fk(pit_stops, "pit_stops", "driver_id", drivers, "drivers")

    # ---------------- write silver ----------------
    print("Writing silver tables")
    write(races, "races")
    write(results, "results")
    write(drivers, "drivers")
    write(constructors, "constructors")
    write(status, "status")
    write(circuits, "circuits")
    write(qualifying, "qualifying")
    write(pit_stops, "pit_stops")

    report = spark.createDataFrame(issues)
    report.coalesce(1).write.mode("overwrite").option("header", True).csv(quality_path() + "/quality_report_csv")
    report.coalesce(1).write.mode("overwrite").json(quality_path() + "/quality_report_json")
    print("Quality report:")
    print(to_json([i for i in issues if i["rows_affected"] > 0]))
    spark.stop()


if __name__ == "__main__":
    main()
