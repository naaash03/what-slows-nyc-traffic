"""
validate_clean_data.py
CUS 681 semester project (Adam Nash): What slows NYC traffic?

Regression check for the cleaned data layer. It reads ONLY the Parquet tables
under clean\\ (never the raw CSVs), recomputes the project's known numbers with
Spark, and compares them with the values that came from the raw CSVs in the
Week 5, 6 and 7 notebooks.

    python clean\\validate_clean_data.py

The SQL for checks C, D, E, F and G is the Week 6 notebook SQL. The only edits
are the table names and the snake_case column names of the clean tables.

Tolerances: 0.005 on mph, 0.0005 on gaps, 0.05 on percentages (they are quoted
to one decimal), exact on counts. Anything outside is a FAIL. The expected
values below are fixed. If a line fails, fix the cleaning step, not the number.
Three permit counts (check E street opening, check F 3-5 and 6-10 buckets) were
updated once, on Nov 11, 2026, after the difference was traced to two permits
that the notebooks' CSV read had lost. The reason is written next to each one.

Output: a PASS / FAIL table on screen and in clean\\VALIDATION_REPORT.md.
"""

import glob
import os
import sys
import time

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
from pyspark.sql import SparkSession

CLEAN_DIR = os.path.dirname(os.path.abspath(__file__))
t_start = time.time()

spark = (SparkSession.builder
         .appName("CUS681-validate-clean-data")
         .master("local[*]")
         .config("spark.driver.host", "localhost")
         .config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.shuffle.partitions", "64")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def load(view, *parts):
    """Register one clean table as a temp view.

    Spark on Windows without winutils cannot list a folder, so it is given the
    list of .parquet files. basePath lets it still read year=YYYY from the
    bus_all partition folders."""
    folder = os.path.join(CLEAN_DIR, *parts)
    files = glob.glob(os.path.join(folder, "**", "*.parquet"), recursive=True)
    spark.read.option("basePath", folder).parquet(*files).createOrReplaceTempView(view)


load("raw_bus_2025", "raw_parquet", "bus_2025_present")
load("raw_bus_hist", "raw_parquet", "bus_2023_2024")
load("raw_permits", "raw_parquet", "permits")
load("raw_dsny", "raw_parquet", "dsny_frequencies")
load("raw_flood_events", "raw_parquet", "flood_events")
load("raw_flood_sensors", "raw_parquet", "flood_sensors")
load("noaa_weather", "raw_parquet", "noaa_weather")
load("stop_lookup", "stop_lookup")
load("bus_all", "bus_all")
load("bus_clean", "bus_clean")
load("roadway_permits_clean", "roadway_permits")
load("flood_days", "flood_days")

FILE_2025 = "mta_bus_speeds_2025_present.csv"
FILE_HIST = "mta_bus_speeds_2023_2024.csv"

results = []   # (section, check, expected, actual, difference, status)

TOL = {"count": 0, "mph": 0.005, "gap": 0.0005, "pct": 0.05}
EPS = 1e-9     # floating point slack on top of the tolerance


def check(section, label, expected, actual, kind):
    if actual is None:
        results.append((section, label, expected, "missing", "", "FAIL"))
        return
    diff = actual - expected
    ok = abs(diff) <= TOL[kind] + EPS
    if kind == "count":
        row = (f"{expected:,}", f"{actual:,}", f"{diff:+,}")
    elif kind == "mph":
        row = (f"{expected:.2f}", f"{actual:.4f}", f"{diff:+.4f}")
    elif kind == "gap":
        row = (f"{expected:+.3f}", f"{actual:+.5f}", f"{diff:+.5f}")
    else:
        row = (f"{expected:.1f}%", f"{actual:.3f}%", f"{diff:+.3f}")
    results.append((section, label) + row + ("PASS" if ok else "FAIL",))


def info(section, label, actual):
    """A number shown for context. It has no expected value and is not graded."""
    results.append((section, label, "", actual, "", "INFO"))


def one(sql):
    return spark.sql(sql).collect()[0][0]


# ----------------------------------------------------------------------------
# A. Row counts
# ----------------------------------------------------------------------------
check("A", "raw_parquet bus_2025_present rows", 9_694_073, one("SELECT COUNT(*) FROM raw_bus_2025"), "count")
check("A", "raw_parquet bus_2023_2024 rows", 11_656_097, one("SELECT COUNT(*) FROM raw_bus_hist"), "count")
# The permit count of 3,959,124 was Spark counting physical lines of the CSV.
# The clean table holds true records, plus the number of line breaks inside
# each record, so records + line breaks rebuilds the raw line count.
check("A", "raw_parquet permits, raw CSV lines (records + embedded line breaks)", 3_959_124,
      one("SELECT COUNT(*) + SUM(embedded_line_breaks) FROM raw_permits"), "count")
info("A", "raw_parquet permits, true records stored", f"{one('SELECT COUNT(*) FROM raw_permits'):,}")
info("A", "raw_parquet permits, records with an embedded line break",
     f"{one('SELECT COUNT(*) FROM raw_permits WHERE embedded_line_breaks > 0'):,}")
check("A", "raw_parquet dsny_frequencies rows", 610, one("SELECT COUNT(*) FROM raw_dsny"), "count")
check("A", "raw_parquet flood_events rows", 3_526, one("SELECT COUNT(*) FROM raw_flood_events"), "count")
check("A", "raw_parquet flood_sensors rows", 491, one("SELECT COUNT(*) FROM raw_flood_sensors"), "count")
check("A", "raw_parquet noaa_weather rows", 4_155, one("SELECT COUNT(*) FROM noaa_weather"), "count")
check("A", "stop_lookup rows", 3_874, one("SELECT COUNT(*) FROM stop_lookup"), "count")
check("A", "stop_lookup stops inside a DSNY zone", 3_763,
      one("SELECT COUNT(*) FROM stop_lookup WHERE freq_refuse IS NOT NULL"), "count")
check("A", "bus_all rows (both files)", 9_694_073 + 11_656_097, one("SELECT COUNT(*) FROM bus_all"), "count")
check("A", "bus_all reliable rows, 2025+ file", 8_360_178,
      one(f"SELECT COUNT(*) FROM bus_all WHERE reliable AND source_file = '{FILE_2025}'"), "count")
check("A", "bus_all reliable rows, 2023-2024 file", 10_233_039,
      one(f"SELECT COUNT(*) FROM bus_all WHERE reliable AND source_file = '{FILE_HIST}'"), "count")
r = spark.sql("""SELECT COUNT(*) AS n,
                        SUM(CASE WHEN pickup_day THEN 1 ELSE 0 END) AS p,
                        SUM(CASE WHEN NOT pickup_day THEN 1 ELSE 0 END) AS np
                 FROM bus_clean""").collect()[0]
check("A", "bus_clean rows", 7_144_083, r["n"], "count")
check("A", "bus_clean pickup_day = true", 2_853_076, r["p"], "count")
check("A", "bus_clean pickup_day = false", 4_291_007, r["np"], "count")

# ----------------------------------------------------------------------------
# B. Afternoon speed by day of week (Week 6 Query C), 2025+ file, reliable rows
# ----------------------------------------------------------------------------
rows = spark.sql(f"""
    SELECT day_of_week,
           SUM(average_road_speed * bus_trip_count) / SUM(bus_trip_count) AS mph
    FROM bus_all
    WHERE source_file = '{FILE_2025}' AND reliable AND hour_of_day BETWEEN 14 AND 17
    GROUP BY day_of_week""").collect()
got = {x["day_of_week"]: x["mph"] for x in rows}
for day, exp in [("Friday", 7.04), ("Thursday", 7.07), ("Wednesday", 7.11), ("Tuesday", 7.13),
                 ("Monday", 7.24), ("Saturday", 7.58), ("Sunday", 7.86)]:
    check("B", f"afternoon mph, {day}", exp, got.get(day), "mph")

# ----------------------------------------------------------------------------
# C. Pickup vs non-pickup by time band (Week 6 research query)
# ----------------------------------------------------------------------------
rows = spark.sql("""
    SELECT time_band,
           SUM(CASE WHEN pickup_day THEN speed_mph * trips END) / SUM(CASE WHEN pickup_day THEN trips END)         AS pickup_mph,
           SUM(CASE WHEN NOT pickup_day THEN speed_mph * trips END) / SUM(CASE WHEN NOT pickup_day THEN trips END) AS non_pickup_mph
    FROM bus_clean
    GROUP BY time_band""").collect()
got = {x["time_band"]: x for x in rows}
BANDS = ["1 AM rush (6-9)", "2 Midday (10-13)", "3 Afternoon (14-17)", "4 Evening (18-21)", "5 Overnight (22-5)"]
for band, (p, npk, gap) in zip(BANDS, [(8.10, 8.52, -0.418), (7.28, 7.71, -0.428), (6.93, 7.26, -0.330),
                                       (8.12, 8.49, -0.371), (10.08, 10.47, -0.387)]):
    g = got.get(band)
    check("C", f"{band} pickup mph", p, g and g["pickup_mph"], "mph")
    check("C", f"{band} non-pickup mph", npk, g and g["non_pickup_mph"], "mph")
    check("C", f"{band} gap", gap, g and g["pickup_mph"] - g["non_pickup_mph"], "gap")

# ----------------------------------------------------------------------------
# D. Adjusted gap and placebo (Week 6 bonus query 1, unchanged except that the
#    final ROUND is left off so the full value can be compared)
# ----------------------------------------------------------------------------
rows = spark.sql("""
WITH baseline AS (
    SELECT day_of_week, hour_of_day,
           SUM(speed_mph * trips) / SUM(trips) AS citywide_mph
    FROM bus_clean
    GROUP BY day_of_week, hour_of_day
),
adjusted AS (
    SELECT c.*,
           c.speed_mph - b.citywide_mph AS speed_vs_citywide,
           instr(c.freq_refuse,
                 CASE c.day_of_week WHEN 'Tuesday' THEN 'Mon' WHEN 'Wednesday' THEN 'Tue'
                                    WHEN 'Thursday' THEN 'Wed' WHEN 'Friday' THEN 'Thu'
                                    WHEN 'Saturday' THEN 'Fri' ELSE 'none' END) > 0 AS day_after_pickup
    FROM bus_clean c
    JOIN baseline b
      ON c.day_of_week = b.day_of_week AND c.hour_of_day = b.hour_of_day
),
per_segment AS (
    SELECT route_id, direction, route_type, stop_order, stop_id, hour_of_day, time_band,
           AVG(CASE WHEN pickup_day THEN speed_vs_citywide END)           AS pickup_resid,
           AVG(CASE WHEN NOT pickup_day THEN speed_vs_citywide END)       AS other_resid,
           AVG(CASE WHEN day_after_pickup THEN speed_vs_citywide END)     AS placebo_resid,
           AVG(CASE WHEN NOT day_after_pickup THEN speed_vs_citywide END) AS placebo_other_resid
    FROM adjusted
    GROUP BY route_id, direction, route_type, stop_order, stop_id, hour_of_day, time_band
)
SELECT time_band,
       AVG(pickup_resid - other_resid)           AS adjusted_gap_mph,
       AVG(placebo_resid - placebo_other_resid)  AS placebo_gap_mph
FROM per_segment
WHERE pickup_resid IS NOT NULL AND other_resid IS NOT NULL
  AND placebo_resid IS NOT NULL AND placebo_other_resid IS NOT NULL
GROUP BY time_band""").collect()
got = {x["time_band"]: x for x in rows}
for band, (adj, plc) in zip(BANDS, [(-0.030, 0.026), (-0.014, 0.015), (-0.008, 0.008),
                                    (0.001, -0.004), (0.007, -0.014)]):
    g = got.get(band)
    check("D", f"{band} adjusted gap", adj, g and g["adjusted_gap_mph"], "gap")
    check("D", f"{band} placebo gap", plc, g and g["placebo_gap_mph"], "gap")

# ----------------------------------------------------------------------------
# E. Roadway permits active in Jan 2025 to Aug 2026 (Week 6 roadway_permits
#    view: window filter, then one row per active month). The notebook never
#    saw permits whose record has an embedded line break, so those are left
#    out here to reproduce it. The count with them included is shown as INFO.
# ----------------------------------------------------------------------------
ROADWAY_VIEW_SQL = """
CREATE OR REPLACE TEMP VIEW {view} AS
WITH in_window AS (
    SELECT *
    FROM roadway_permits_clean
    WHERE work_start <= DATE'2026-08-31'
      AND work_end   >= DATE'2025-01-01'
      AND {keep}
)
SELECT permit_number, permit_series, x_ft, y_ft, month_start
FROM in_window
LATERAL VIEW explode(sequence(trunc(greatest(work_start, DATE'2025-01-01'), 'MM'),
                              trunc(least(work_end, DATE'2026-08-31'), 'MM'),
                              INTERVAL 1 MONTH)) m AS month_start
"""
spark.sql(ROADWAY_VIEW_SQL.format(view="roadway_permits", keep="NOT lost_in_csv_line_read"))
spark.sql(ROADWAY_VIEW_SQL.format(view="roadway_permits_everything", keep="TRUE"))


def permits_in_window(view):
    rows = spark.sql(f"SELECT permit_series, COUNT(DISTINCT permit_number) AS n FROM {view} GROUP BY 1").collect()
    return {x["permit_series"]: x["n"] for x in rows}


got = permits_in_window("roadway_permits")
# Expected value updated Nov 11, 2026: 20,119 -> 20,121.
# The Week 6 notebook read the permits CSV with Spark's default reader, which
# mis-split two permits (B012025188A71 and Q012025188A03) whose comment holds
# an escaped inch mark (15"" sewer pipe) and so lost their location. The clean
# table reads them correctly. Every other permit matches the notebook exactly.
check("E", "street opening permits in window", 20_121, got.get("STREET OPENING PERMIT"), "count")
check("E", "paving and milling permits in window", 5_789, got.get("DOT IN-HOUSE PAVING AND MILLING"), "count")
got_all = permits_in_window("roadway_permits_everything")
info("E", "street opening, counting permits the line-by-line CSV read lost",
     f"{got_all.get('STREET OPENING PERMIT'):,}")
info("E", "paving and milling, counting permits the line-by-line CSV read lost",
     f"{got_all.get('DOT IN-HOUSE PAVING AND MILLING'):,}")

# ----------------------------------------------------------------------------
# F. Construction table (Week 6 segment_points, segment_month_permits and
#    construction query). bus_all already carries the State Plane position of
#    both stops, so the two stop_lookup joins of the notebook are not needed.
# ----------------------------------------------------------------------------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW segment_points AS
WITH ends AS (
    SELECT DISTINCT route_id, direction, stop_order,
                    timepoint_stop_id AS stop_id, next_timepoint_stop_id AS next_stop_id,
                    x_ft AS x1, y_ft AS y1, next_x_ft AS x2, next_y_ft AS y2
    FROM bus_all
    WHERE source_file = '{FILE_2025}' AND x_ft IS NOT NULL AND next_x_ft IS NOT NULL
)
SELECT route_id, direction, stop_order, stop_id, next_stop_id, px, py
FROM ends
LATERAL VIEW inline(array(named_struct('px', x1, 'py', y1),
                          named_struct('px', (x1 + x2) / 2, 'py', (y1 + y2) / 2),
                          named_struct('px', x2, 'py', y2))) p AS px, py
""")
spark.sql("""
CREATE OR REPLACE TEMP VIEW segment_month_permits AS
WITH sp AS (
    SELECT s.*, CAST(floor(px / 1000) AS BIGINT) + dx AS gx, CAST(floor(py / 1000) AS BIGINT) + dy AS gy
    FROM segment_points s
    LATERAL VIEW explode(array(-1, 0, 1)) ax AS dx
    LATERAL VIEW explode(array(-1, 0, 1)) ay AS dy
),
pm AS (
    SELECT *, CAST(floor(x_ft / 1000) AS BIGINT) AS gx, CAST(floor(y_ft / 1000) AS BIGINT) AS gy
    FROM roadway_permits
)
SELECT sp.route_id, sp.direction, sp.stop_order, sp.stop_id, sp.next_stop_id, pm.month_start,
       COUNT(DISTINCT pm.permit_number) AS nearby_permits
FROM sp
JOIN pm ON sp.gx = pm.gx AND sp.gy = pm.gy
WHERE (sp.px - pm.x_ft) * (sp.px - pm.x_ft) + (sp.py - pm.y_ft) * (sp.py - pm.y_ft) <= 500 * 500
GROUP BY sp.route_id, sp.direction, sp.stop_order, sp.stop_id, sp.next_stop_id, pm.month_start
""")
rows = spark.sql(f"""
WITH seg_month AS (
    SELECT route_id, direction, stop_order,
           timepoint_stop_id AS stop_id, next_timepoint_stop_id AS next_stop_id,
           month_start,
           SUM(average_road_speed * bus_trip_count) / SUM(bus_trip_count) AS seg_mph
    FROM bus_all
    WHERE source_file = '{FILE_2025}'
      AND reliable
      AND hour_of_day BETWEEN 6 AND 21
    GROUP BY route_id, direction, stop_order, timepoint_stop_id, next_timepoint_stop_id, month_start
),
with_permits AS (
    SELECT m.*, COALESCE(p.nearby_permits, 0) AS nearby_permits
    FROM seg_month m
    LEFT JOIN segment_month_permits p
      ON  m.route_id = p.route_id AND m.direction = p.direction AND m.stop_order = p.stop_order
      AND m.stop_id = p.stop_id AND m.next_stop_id = p.next_stop_id AND m.month_start = p.month_start
),
adjusted AS (
    SELECT w.*,
           w.seg_mph
             - AVG(w.seg_mph) OVER (PARTITION BY route_id, direction, stop_order, stop_id, next_stop_id)
             - (AVG(w.seg_mph) OVER (PARTITION BY month_start) - AVG(w.seg_mph) OVER ())  AS speed_vs_normal
    FROM with_permits w
)
SELECT CASE WHEN nearby_permits = 0 THEN '0 permits'
            WHEN nearby_permits <= 2 THEN '1-2 permits'
            WHEN nearby_permits <= 5 THEN '3-5 permits'
            WHEN nearby_permits <= 10 THEN '6-10 permits'
            ELSE '11+ permits' END        AS nearby_roadway_permits,
       COUNT(*)                           AS segment_months,
       AVG(seg_mph)                       AS avg_mph,
       AVG(speed_vs_normal)               AS mph_vs_segment_normal
FROM adjusted
GROUP BY 1""").collect()
got = {x["nearby_roadway_permits"]: x for x in rows}
# Expected counts updated Nov 11, 2026: 3-5 permits
# 7,589 -> 7,588 and 6-10 permits 4,933 -> 4,934. One of the two recovered
# permits (see check E) sits within 500 ft of a segment that already had 5.
for band, (n, raw_mph, vs) in [("0 permits", (56_957, 9.27, -0.012)), ("1-2 permits", (10_244, 9.24, 0.030)),
                               ("3-5 permits", (7_588, 8.66, 0.025)), ("6-10 permits", (4_934, 8.19, 0.027)),
                               ("11+ permits", (2_288, 7.02, 0.025))]:
    g = got.get(band)
    check("F", f"{band}: segment-months", n, g and g["segment_months"], "count")
    check("F", f"{band}: raw avg mph", raw_mph, g and g["avg_mph"], "mph")
    check("F", f"{band}: mph vs own normal", vs, g and g["mph_vs_segment_normal"], "gap")

# ----------------------------------------------------------------------------
# G. Share of station-days with street flooding by rain band (Week 6 rain query)
# ----------------------------------------------------------------------------
rows = spark.sql("""
WITH station_days AS (
    SELECT w.station, w.date AS day, w.prcp,
           CASE WHEN w.prcp = 0    THEN '1 dry (0 in)'
                WHEN w.prcp < 0.25 THEN '2 light (<0.25 in)'
                WHEN w.prcp < 0.5  THEN '3 moderate (0.25-0.5 in)'
                WHEN w.prcp < 1.0  THEN '4 heavy (0.5-1 in)'
                WHEN w.prcp < 2.0  THEN '5 very heavy (1-2 in)'
                ELSE '6 extreme (2+ in)' END AS rain_band
    FROM noaa_weather w
    WHERE w.prcp IS NOT NULL
      AND w.date BETWEEN (SELECT MIN(flood_date) FROM flood_days) AND (SELECT MAX(flood_date) FROM flood_days)
),
floods_per_day AS (
    SELECT station, flood_date, COUNT(*) AS events, AVG(max_depth_in) AS avg_depth
    FROM flood_days
    GROUP BY station, flood_date
)
SELECT d.rain_band,
       COUNT(*)                                                        AS station_days,
       SUM(CASE WHEN f.events IS NOT NULL THEN 1 ELSE 0 END)           AS days_with_flooding,
       100 * AVG(CASE WHEN f.events IS NOT NULL THEN 1.0 ELSE 0.0 END) AS pct_days_with_flooding
FROM station_days d
LEFT JOIN floods_per_day f ON d.station = f.station AND d.day = f.flood_date
GROUP BY d.rain_band""").collect()
got = {x["rain_band"]: x for x in rows}
for band, pct in [("1 dry (0 in)", 1.2), ("2 light (<0.25 in)", 9.4), ("3 moderate (0.25-0.5 in)", 16.7),
                  ("4 heavy (0.5-1 in)", 25.0), ("5 very heavy (1-2 in)", 34.2), ("6 extreme (2+ in)", 76.0)]:
    g = got.get(band)
    check("G", f"{band}: % station-days with flooding", pct, g and float(g["pct_days_with_flooding"]), "pct")
g = got.get("1 dry (0 in)")
check("G", "dry: station-days", 2_690, g and g["station_days"], "count")
check("G", "dry: station-days with flooding", 31, g and g["days_with_flooding"], "count")
g = got.get("6 extreme (2+ in)")
check("G", "extreme: station-days", 25, g and g["station_days"], "count")
check("G", "extreme: station-days with flooding", 19, g and g["days_with_flooding"], "count")

# ----------------------------------------------------------------------------
# H. Citywide 6am to 9pm speed by year, reliable rows, both files
# ----------------------------------------------------------------------------
rows = spark.sql("""
    SELECT year, SUM(average_road_speed * bus_trip_count) / SUM(bus_trip_count) AS mph
    FROM bus_all
    WHERE reliable AND hour_of_day BETWEEN 6 AND 21
    GROUP BY year""").collect()
got = {x["year"]: x["mph"] for x in rows}
for year, exp in [(2023, 7.90), (2024, 7.77), (2025, 7.94), (2026, 7.95)]:
    check("H", f"6am-9pm mph, {year}", exp, got.get(year), "mph")

# ----------------------------------------------------------------------------
# I. Taxi tables (added Nov 11, 2026). INFO lines only, nothing is graded,
#    because these tables are new and have no earlier notebook number to match.
#    Written by build_taxi_data.py. Skipped if that script has not been run.
# ----------------------------------------------------------------------------
if os.path.isdir(os.path.join(CLEAN_DIR, "taxi", "trips")):
    load("taxi_trips", "taxi", "trips")
    load("taxi_zone_hour", "taxi", "zone_hour")
    load("taxi_zones", "taxi", "zones")
    for x in spark.sql("""SELECT service, COUNT(*) AS n, MIN(to_date(pickup_ts)) AS d0, MAX(to_date(pickup_ts)) AS d1
                          FROM taxi_trips GROUP BY service ORDER BY service""").collect():
        info("I", f"taxi trips rows, service = {x['service']}", f"{x['n']:,}")
        info("I", f"taxi trips first and last pickup date, service = {x['service']}", f"{x['d0']} to {x['d1']}")
    info("I", "taxi trips rows, all services", f"{one('SELECT COUNT(*) FROM taxi_trips'):,}")
    info("I", "taxi zone_hour rows", f"{one('SELECT COUNT(*) FROM taxi_zone_hour'):,}")
    info("I", "taxi zone_hour trips (should equal trips rows)", f"{one('SELECT SUM(trips) FROM taxi_zone_hour'):,}")
    info("I", "taxi zones rows", f"{one('SELECT COUNT(*) FROM taxi_zones'):,}")
    info("I", "taxi zones with a shape", f"{one('SELECT COUNT(*) FROM taxi_zones WHERE geometry_wkt IS NOT NULL'):,}")

spark.stop()

# ----------------------------------------------------------------------------
# Report
# ----------------------------------------------------------------------------
SECTIONS = {
    "A": "Row counts",
    "B": "Afternoon (2pm to 5:59pm) speed by day, 2025+ file, reliable rows",
    "C": "bus_clean, pickup vs non-pickup by time band",
    "D": "Adjusted gap and placebo gap by time band",
    "E": "Roadway permits active Jan 2025 to Aug 2026",
    "F": "Construction table, permits within 500 ft",
    "G": "Station-days with flooding by rain band",
    "H": "Citywide 6am to 9pm mph by year, reliable rows",
    "I": "Taxi tables (context only, not graded)",
}
n_pass = sum(1 for r in results if r[5] == "PASS")
n_fail = sum(1 for r in results if r[5] == "FAIL")
elapsed = time.time() - t_start

lines = ["# Clean data validation report", "",
         f"Run: {time.strftime('%Y-%m-%d %H:%M:%S')}, Spark reading only the Parquet tables in `clean\\`. "
         f"Took {elapsed:.0f} seconds.", "",
         f"**Result: {'ALL PASS' if n_fail == 0 else 'FAILED'}** ({n_pass} pass, {n_fail} fail). "
         "INFO lines are context and are not graded.", "",
         "Tolerances: 0.005 on mph, 0.0005 on gaps, 0.05 on percentages, exact on counts. "
         "Speeds are trip weighted: SUM(speed * trips) / SUM(trips).", ""]
for sec, title in SECTIONS.items():
    lines += [f"## {sec}. {title}", "", "| Check | Expected | Actual | Difference | Status |", "|---|---:|---:|---:|---|"]
    lines += [f"| {r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} |" for r in results if r[0] == sec]
    lines.append("")
report = "\n".join(lines)
with open(os.path.join(CLEAN_DIR, "VALIDATION_REPORT.md"), "w", encoding="utf-8") as f:
    f.write(report)

print()
for r in results:
    print(f"{r[5]:<5} {r[0]}  {r[1]:<68} exp {r[2]:>12}  act {r[3]:>14}  diff {r[4]:>10}")
print(f"\n{n_pass} PASS, {n_fail} FAIL, {elapsed:.0f}s. Report: clean\\VALIDATION_REPORT.md")
sys.exit(1 if n_fail else 0)
