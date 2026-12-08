"""Step 2 - Silver -> Gold: star schema + answer tables.

Research question: is starting from pole position more decisive than it used to be?
Metric: per decade (1950-2021), share of Grands Prix won by the car that started from
grid slot 1. Unit = one race: 3 races of the 1950s have two credited winners (shared
drives); a race counts as "won from pole" if its winning car started from grid 1.
Pit-lane starts (grid = 0) are never treated as pole.

Star schema (same approach as the Trino star schema lab):
  fact_race_results   one row per car classified in a race (grain of silver.results)
  dim_race            one row per Grand Prix (year, decade, round, date)
  dim_driver          one row per driver
  dim_constructor     one row per constructor
  dim_circuit         one row per circuit
  dim_status          one row per finishing status
Dimensions use surrogate keys generated in gold; the silver id is kept as an attribute.

Answer tables, built only from the star schema:
  pole_win_rate_by_decade   THE answer
  pole_win_rate_by_season   same metric per season (chart in the report)
  pole_win_rate_by_circuit  circuits with at least 10 Grands Prix
  driver_wins               wins per driver (used by the independent verification)

Run: spark-submit --driver-memory 512m src/02_silver_to_gold.py
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import banner, get_spark, gold_path, silver_path


def surrogate(df, key_name, order_col):
    return df.withColumn(key_name, F.row_number().over(Window.orderBy(order_col)))


def main():
    banner("02_silver_to_gold")
    spark = get_spark("f1-silver-to-gold")
    s = {t: spark.read.parquet(silver_path(t)) for t in
         ["results", "races", "drivers", "constructors", "circuits", "status"]}

    # ---------------- dimensions ----------------
    dim_race = surrogate(
        s["races"].filter("has_results").select(
            "race_id", "year", (F.floor(F.col("year") / 10) * 10).cast("int").alias("decade"),
            "round", "race_name", "race_date", "circuit_id"),
        "race_key", "race_id")
    dim_driver = surrogate(
        s["drivers"].select("driver_id", "driver_ref", "driver_name", "forename", "surname",
                            "date_of_birth", "nationality"),
        "driver_key", "driver_id")
    dim_constructor = surrogate(
        s["constructors"].select("constructor_id", "constructor_name", "constructor_nationality"),
        "constructor_key", "constructor_id")
    dim_circuit = surrogate(
        s["circuits"].select("circuit_id", "circuit_name", "location", "country", "lat", "lng"),
        "circuit_key", "circuit_id")
    dim_status = surrogate(s["status"], "status_key", "status_id")

    # ---------------- fact ----------------
    fact = (
        s["results"].alias("r")
        .join(dim_race.select("race_id", "race_key", "circuit_id"), "race_id")  # drops races without results
        .join(dim_circuit.select("circuit_id", "circuit_key"), "circuit_id", "left")
        .join(dim_driver.select("driver_id", "driver_key"), "driver_id", "left")
        .join(dim_constructor.select("constructor_id", "constructor_key"), "constructor_id", "left")
        .join(dim_status.select("status_id", "status_key"), "status_id", "left")
        .select(
            "result_id", "race_key", "driver_key", "constructor_key", "circuit_key", "status_key",
            "grid", "grid_position", "pit_lane_start", "finish_position", "finish_code",
            "position_order", "points", "laps", "is_shared_drive",
            (F.col("position_order") == 1).alias("is_winner"),
            (F.col("grid") == 1).alias("started_from_pole"),
        )
    )

    tables = {"dim_race": dim_race.drop("circuit_id"), "dim_driver": dim_driver,
              "dim_constructor": dim_constructor, "dim_circuit": dim_circuit,
              "dim_status": dim_status, "fact_race_results": fact}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(gold_path(name))
        print(f"-> wrote {gold_path(name)} ({df.count()} rows)")

    # Validation of the star: no result lost or duplicated, every key found
    n_silver = s["results"].join(s["races"].filter("has_results"), "race_id", "left_semi").count()
    n_fact = fact.count()
    missing = fact.filter(F.col("driver_key").isNull() | F.col("constructor_key").isNull()
                          | F.col("circuit_key").isNull() | F.col("status_key").isNull()).count()
    print(f"star schema check: silver results={n_silver}, fact rows={n_fact}, rows with a missing key={missing}")
    assert n_silver == n_fact and missing == 0, "star schema validation failed"

    # ---------------- answer tables (from the star only) ----------------
    f = spark.read.parquet(gold_path("fact_race_results"))
    r = spark.read.parquet(gold_path("dim_race"))
    c = spark.read.parquet(gold_path("dim_circuit"))
    d = spark.read.parquet(gold_path("dim_driver"))

    per_race = (f.filter("is_winner").join(r, "race_key").join(c, "circuit_key")
                .groupBy("race_key", "year", "decade", "circuit_name")
                .agg(F.max(F.col("started_from_pole").cast("int")).alias("won_from_pole"),
                     F.min("grid_position").alias("winner_grid")))

    def rate(df, keys):
        return (df.groupBy(*keys).agg(
                    F.count("*").alias("races"),
                    F.sum("won_from_pole").alias("pole_wins"),
                    F.sum((F.col("winner_grid") <= 3).cast("int")).alias("wins_from_top3"),
                    F.round(F.avg("winner_grid"), 2).alias("avg_winner_grid"))
                .withColumn("pole_win_rate_pct", F.round(100 * F.col("pole_wins") / F.col("races"), 1))
                .withColumn("top3_win_rate_pct", F.round(100 * F.col("wins_from_top3") / F.col("races"), 1)))

    answers = {
        "pole_win_rate_by_decade": rate(per_race, ["decade"]).orderBy("decade"),
        "pole_win_rate_by_season": rate(per_race, ["year"]).orderBy("year"),
        "pole_win_rate_by_circuit": rate(per_race, ["circuit_name"]).filter("races >= 10")
                                    .orderBy(F.desc("pole_win_rate_pct")),
        "driver_wins": (f.filter("is_winner").join(d, "driver_key")
                        .groupBy("driver_key", "driver_ref", "driver_name")
                        .agg(F.count("*").alias("wins")).orderBy(F.desc("wins"))),
    }
    for name, df in answers.items():
        df.coalesce(1).write.mode("overwrite").parquet(gold_path(name))
        print(f"-> wrote {gold_path(name)}")

    print("\nANSWER - share of Grands Prix won from pole position, per decade")
    answers["pole_win_rate_by_decade"].show(truncate=False)
    print("Circuits where pole matters most / least (>= 10 GPs)")
    answers["pole_win_rate_by_circuit"].show(5, truncate=False)
    answers["pole_win_rate_by_circuit"].orderBy("pole_win_rate_pct").show(5, truncate=False)
    print("Top 5 drivers by wins")
    answers["driver_wins"].show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
