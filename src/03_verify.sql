-- Step 3 - Independent verification with DuckDB (second engine, no Spark code reused).
-- Run through src/03_verify.sh, which replaces __BASE__ by s3://<bucket> (or a local folder).
-- On Onyxia, S3 access uses the persistent secret `s3_onyxia_connection` (see the DuckDB lab).

.mode box
SELECT now() AS run_at, '__BASE__' AS base;

-- Raw bronze files, read as text: nothing is shared with the Spark job.
CREATE VIEW raw_results AS SELECT * FROM read_csv('__BASE__/bronze/f1/results.csv', header = true, all_varchar = true);
CREATE VIEW raw_races   AS SELECT * FROM read_csv('__BASE__/bronze/f1/races.csv',   header = true, all_varchar = true);
CREATE VIEW raw_drivers AS SELECT * FROM read_csv('__BASE__/bronze/f1/drivers.csv', header = true, all_varchar = true);

-- Check 1: pole win rate per decade, recomputed from bronze in SQL, compared with the Spark gold table.
CREATE TABLE duck_decade AS
WITH winners AS (
    SELECT r.raceId, CAST(ra.year AS INT) AS year, CAST(r.grid AS INT) AS grid
    FROM raw_results r JOIN raw_races ra USING (raceId)
    WHERE CAST(r.positionOrder AS INT) = 1
), per_race AS (
    SELECT raceId, (year // 10) * 10 AS decade, max((grid = 1)::INT) AS won_from_pole
    FROM winners GROUP BY ALL
)
SELECT decade, count(*) AS races, sum(won_from_pole) AS pole_wins,
       round(100.0 * sum(won_from_pole) / count(*), 1) AS pole_win_rate_pct
FROM per_race GROUP BY decade;

CREATE TABLE spark_decade AS
SELECT decade, races, pole_wins, pole_win_rate_pct
FROM read_parquet('__BASE__/gold/f1/pole_win_rate_by_decade/*.parquet');

CREATE TABLE check1 AS
SELECT coalesce(d.decade, s.decade) AS decade,
       d.races AS duck_races, s.races AS spark_races,
       d.pole_wins AS duck_pole_wins, s.pole_wins AS spark_pole_wins,
       d.pole_win_rate_pct AS duck_pct, s.pole_win_rate_pct AS spark_pct,
       (d.races = s.races AND d.pole_wins = s.pole_wins AND d.pole_win_rate_pct = s.pole_win_rate_pct) AS match
FROM duck_decade d FULL JOIN spark_decade s USING (decade)
ORDER BY decade;
SELECT 'Check 1 - pole win rate per decade: DuckDB on bronze CSV vs Spark gold Parquet' AS check_name;
FROM check1;

-- Check 2: official figures for Michael Schumacher.
--   91 wins:            formula1.com (Hamilton & Schumacher's 91 wins compared)
--   68 poles, 40 wins from pole: racingnews365.com/formula-1-drivers/michael-schumacher
CREATE TABLE check2 AS
WITH msc AS (
    SELECT r.* FROM raw_results r JOIN raw_drivers d USING (driverId)
    WHERE d.driverRef = 'michael_schumacher'
)
SELECT 'wins' AS metric,
       (SELECT count(*) FROM msc WHERE CAST(positionOrder AS INT) = 1) AS duckdb_bronze,
       (SELECT wins FROM read_parquet('__BASE__/gold/f1/driver_wins/*.parquet')
        WHERE driver_ref = 'michael_schumacher') AS spark_gold,
       91 AS official
UNION ALL
SELECT 'starts from grid 1 (poles)', (SELECT count(*) FROM msc WHERE grid = '1'), NULL, 68
UNION ALL
SELECT 'wins from grid 1', (SELECT count(*) FROM msc WHERE grid = '1' AND CAST(positionOrder AS INT) = 1), NULL, 40;
SELECT 'Check 2 - Michael Schumacher vs official figures' AS check_name;
SELECT *, (duckdb_bronze = official AND coalesce(spark_gold, official) = official) AS match FROM check2;

-- Check 3: why the key matters. Grouping on the surname merges Michael and Ralf.
SELECT 'Check 3 - pitfall: aggregating on surname instead of driverId' AS check_name;
SELECT d.surname, count(*) AS wins, string_agg(DISTINCT d.forename, ' + ') AS drivers_merged
FROM raw_results r JOIN raw_drivers d USING (driverId)
WHERE CAST(r.positionOrder AS INT) = 1 AND d.surname = 'Schumacher'
GROUP BY d.surname;

-- Final verdict: raises an error (non-zero exit code) if any check failed.
SELECT CASE
    WHEN (SELECT bool_and(coalesce(match, false)) FROM check1)
     AND (SELECT bool_and(duckdb_bronze = official AND coalesce(spark_gold, official) = official) FROM check2)
    THEN 'ALL CHECKS PASSED'
    ELSE error('SOME CHECKS FAILED')
END AS result;
