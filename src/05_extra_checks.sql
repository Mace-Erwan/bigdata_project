-- Step 5 - Extra checks on the raw bronze CSV (DuckDB CLI, see 05_extra_checks.sh).
.mode box
CREATE OR REPLACE TEMP VIEW r AS
SELECT * FROM read_csv('__BASE__/bronze/f1/results.csv', header=true, all_varchar=true);
CREATE OR REPLACE TEMP VIEW q AS
SELECT * FROM read_csv('__BASE__/bronze/f1/qualifying.csv', header=true, all_varchar=true);
CREATE OR REPLACE TEMP VIEW ra AS
SELECT * FROM read_csv('__BASE__/bronze/f1/races.csv', header=true, all_varchar=true);

CREATE OR REPLACE TEMP VIEW per_race AS
SELECT ra.raceId, CAST(ra.year AS INT) AS year, (CAST(ra.year AS INT) // 10) * 10 AS decade,
       max(CASE WHEN r.grid = '1' THEN r.driverId END)        AS grid1_driver,
       max(CASE WHEN q.position = '1' THEN q.driverId END)    AS quali1_driver,
       max(CASE WHEN r.positionOrder = '1' THEN r.driverId END) AS winner
FROM ra
JOIN r ON r.raceId = ra.raceId
LEFT JOIN q ON q.raceId = ra.raceId AND q.driverId = r.driverId
GROUP BY ra.raceId, ra.year;

SELECT 'Check 4 - grid slot 1 vs qualifying P1 (races with qualifying data)' AS check_name;
SELECT count(*) AS races_with_qualifying,
       count(*) FILTER (WHERE grid1_driver = quali1_driver) AS same_driver,
       count(*) FILTER (WHERE grid1_driver IS DISTINCT FROM quali1_driver) AS different_driver,
       round(100.0 * count(*) FILTER (WHERE grid1_driver IS DISTINCT FROM quali1_driver) / count(*), 1) AS pct_different
FROM per_race WHERE quali1_driver IS NOT NULL;

SELECT decade,
       count(*) AS races,
       round(100.0 * count(*) FILTER (WHERE winner = grid1_driver)  / count(*), 1) AS win_from_grid1_pct,
       round(100.0 * count(*) FILTER (WHERE winner = quali1_driver) / count(*), 1) AS win_from_quali1_pct
FROM per_race WHERE quali1_driver IS NOT NULL
GROUP BY decade ORDER BY decade;

SELECT 'Check 5 - DuckDB time of the pole-win query on the raw CSV (3 runs, compare with step 6)' AS check_name;
.timer on
WITH w AS (
  SELECT r.raceId, min(CASE WHEN r.grid <> '0' THEN CAST(r.grid AS INT) END) AS winner_grid
  FROM read_csv('__BASE__/bronze/f1/results.csv', header=true, all_varchar=true) r
  WHERE r.positionOrder = '1' GROUP BY r.raceId)
SELECT count(*) AS races, count(*) FILTER (WHERE winner_grid = 1) AS pole_wins,
       round(100.0 * count(*) FILTER (WHERE winner_grid = 1) / count(*), 1) AS pct
FROM w JOIN read_csv('__BASE__/bronze/f1/races.csv', header=true, all_varchar=true) ra ON w.raceId = ra.raceId;
WITH w AS (
  SELECT r.raceId, min(CASE WHEN r.grid <> '0' THEN CAST(r.grid AS INT) END) AS winner_grid
  FROM read_csv('__BASE__/bronze/f1/results.csv', header=true, all_varchar=true) r
  WHERE r.positionOrder = '1' GROUP BY r.raceId)
SELECT count(*) AS races, count(*) FILTER (WHERE winner_grid = 1) AS pole_wins,
       round(100.0 * count(*) FILTER (WHERE winner_grid = 1) / count(*), 1) AS pct
FROM w JOIN read_csv('__BASE__/bronze/f1/races.csv', header=true, all_varchar=true) ra ON w.raceId = ra.raceId;
WITH w AS (
  SELECT r.raceId, min(CASE WHEN r.grid <> '0' THEN CAST(r.grid AS INT) END) AS winner_grid
  FROM read_csv('__BASE__/bronze/f1/results.csv', header=true, all_varchar=true) r
  WHERE r.positionOrder = '1' GROUP BY r.raceId)
SELECT count(*) AS races, count(*) FILTER (WHERE winner_grid = 1) AS pole_wins,
       round(100.0 * count(*) FILTER (WHERE winner_grid = 1) / count(*), 1) AS pct
FROM w JOIN read_csv('__BASE__/bronze/f1/races.csv', header=true, all_varchar=true) ra ON w.raceId = ra.raceId;
.timer off
