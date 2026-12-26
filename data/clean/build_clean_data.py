"""
build_clean_data.py
CUS 681 semester project (Adam Nash): What slows NYC traffic?

Builds the cleaned data layer from the raw CSVs. Run it again any time to
rebuild everything from scratch:

    python clean\\build_clean_data.py

WHAT THIS SCRIPT DOES AND DOES NOT DO
- It NEVER modifies, moves or deletes a raw CSV. It only reads them.
- Everything it writes goes under  <data folder>\\clean\\ .
- It does not invent any new analysis rule. Every rule below was already in
  the Week 5, 6 and 7 notebooks. This script only puts them in one place.

WHY DUCKDB WRITES THE PARQUET FILES
Spark on this Windows laptop has no Hadoop winutils, so Spark can READ files
but fails when it tries to WRITE Parquet ("HADOOP_HOME and hadoop.home.dir are
unset"). DuckDB writes standard Parquet files that Spark can read. For the
same winutils reason Spark here cannot list a FOLDER of Parquet files, so the
notebooks hand Spark the list of .parquet files (see the loader in
DATA_DICTIONARY.md). validate_clean_data.py then re-checks every number with
Spark, reading only these Parquet files.

OUTPUT (all under clean\\)
  raw_parquet\\<table>\\   Step 1  typed copies of the 7 raw files, no rows dropped
  stop_lookup\\            Step 1  copy of the derived stop to DSNY zone lookup
  bus_all\\year=YYYY\\     Step 2  both bus files stacked, with flags and joins
  bus_clean\\              Step 3  same rows as the notebooks' bus_clean view
  roadway_permits\\        Step 4  one row per roadway permit record (point locations)
  roadway_permit_lines\\   Step 4  roadway permits located by a line, one row per straight piece
  flood_days\\             Step 4  non-tidal flood events with NY date and station
  build_summary.json      row counts and seconds per step from the last build
"""

import json
import os
import shutil
import sys
import time

import duckdb

# ----------------------------------------------------------------------------
# Paths. RAW_DIR is the folder that holds the CSVs (the parent of clean\).
# ----------------------------------------------------------------------------
CLEAN_DIR = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.dirname(CLEAN_DIR)
RAW_PARQUET = os.path.join(CLEAN_DIR, "raw_parquet")
TMP_DIR = os.path.join(CLEAN_DIR, "_duckdb_tmp")

BUS_2025_FILE = "mta_bus_speeds_2025_present.csv"
BUS_HIST_FILE = "mta_bus_speeds_2023_2024.csv"
PERMITS_FILE = "dot_street_construction_permits_2022_present.csv"
DSNY_FILE = "dsny_frequencies.csv"
FLOOD_EVENTS_FILE = "floodnet_flood_events.csv"
FLOOD_SENSORS_FILE = "floodnet_sensor_metadata.csv"
NOAA_FILE = "noaa_daily_weather_2023_present.csv"
STOP_LOOKUP_FILE = "stop_lookup_dsny.csv"

# Row counts recorded from the raw CSVs before this cleaning stage existed.
# The build stops if a raw file no longer matches, so a changed or partial
# download can never slip into the clean tables unnoticed.
EXPECTED_RAW_ROWS = {
    "bus_2025_present": 9_694_073,
    "bus_2023_2024": 11_656_097,
    # Permits: 3,959,124 is the number of physical LINES in the CSV (what
    # Spark's default line-by-line reader counted in Weeks 5 to 7). 6,486
    # permit records contain line breaks inside quoted comment fields, so the
    # true number of records is 3,952,462. See the permits rule in Step 1.
    "permits_physical_lines": 3_959_124,
    "dsny_frequencies": 610,
    "flood_events": 3_526,
    "flood_sensors": 491,
    "noaa_weather": 4_155,
    "stop_lookup": 3_874,
}

# Text format of the date columns in the permit, FloodNet and sensor files.
# Same as Spark's 'MM/dd/yyyy hh:mm:ss a' used in the Week 6 notebook.
DATETIME_FMT = "%m/%d/%Y %I:%M:%S %p"
DATE_FMT = "%m/%d/%Y"

con = duckdb.connect()
os.makedirs(TMP_DIR, exist_ok=True)
con.execute(f"SET temp_directory = '{TMP_DIR.replace(os.sep, '/')}'")
con.execute("SET memory_limit = '6GB'")
con.execute("SET preserve_insertion_order = false")  # lets big files stream

summary = {"rows": {}, "seconds": {}}


def raw(name):
    """Path of a raw CSV, with forward slashes for SQL."""
    return os.path.join(RAW_DIR, name).replace(os.sep, "/")


def fresh_dir(*parts):
    """Empty output folder for one table. Only ever touches clean\\."""
    path = os.path.join(CLEAN_DIR, *parts)
    assert os.path.commonpath([path, CLEAN_DIR]) == CLEAN_DIR and path != CLEAN_DIR
    if os.path.exists(path):
        shutil.rmtree(path)
    os.makedirs(path)
    return path.replace(os.sep, "/")


def table_path(*parts):
    return os.path.join(CLEAN_DIR, *parts).replace(os.sep, "/") + "/*.parquet"


def write_table(name, select_sql, *parts, partition_by=None):
    """Run a SELECT and save the result as Parquet in clean\\<parts>\\."""
    t0 = time.time()
    out = fresh_dir(*parts)
    if partition_by:
        con.execute(f"COPY ({select_sql}) TO '{out}' "
                    f"(FORMAT parquet, COMPRESSION zstd, PARTITION_BY ({partition_by}))")
        n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out}/*/*.parquet')").fetchall()[0][0]
    else:
        con.execute(f"COPY ({select_sql}) TO '{out}/part-0.parquet' (FORMAT parquet, COMPRESSION zstd)")
        n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out}/*.parquet')").fetchall()[0][0]
    secs = round(time.time() - t0, 1)
    summary["rows"][name] = n
    summary["seconds"][name] = secs
    print(f"  {name:<28} {n:>12,} rows   {secs:>6.1f}s")
    return n


def require(name, actual, expected):
    if actual != expected:
        sys.exit(f"STOP: {name} has {actual:,} rows, expected {expected:,}. "
                 f"The raw file changed or was parsed differently. Nothing was fixed.")


build_start = time.time()

# ============================================================================
# STEP 1. Typed Parquet copies of the raw files. No rows are dropped here.
#         Column names become snake_case and every column gets a real type.
# ============================================================================
print("STEP 1  raw_parquet (typed copies, no rows dropped)")


def bus_select(file_name):
    # RULE (bus, types): numbers are read as numbers, everything else as text.
    # RULE (bus, Timestamp): the raw "Timestamp" is always the first day of the
    #   month and does not agree with "Day of Week", so it is NOT a real date.
    #   It is kept as text and renamed timestamp_text so nobody uses it as one.
    # RULE (bus, source_file): records which raw file each row came from.
    return f"""
    SELECT CAST("Year" AS INTEGER)                        AS year,
           CAST("Month" AS INTEGER)                       AS month,
           "Timestamp"                                    AS timestamp_text,
           "Day of Week"                                  AS day_of_week,
           CAST("Hour of Day" AS INTEGER)                 AS hour_of_day,
           "Route ID"                                     AS route_id,
           "Direction"                                    AS direction,
           "Borough"                                      AS borough,
           "Route Type"                                   AS route_type,
           CAST("Stop Order" AS INTEGER)                  AS stop_order,
           CAST("Timepoint Stop ID" AS INTEGER)           AS timepoint_stop_id,
           "Timepoint Stop Name"                          AS timepoint_stop_name,
           CAST("Timepoint Stop Latitude" AS DOUBLE)      AS timepoint_stop_latitude,
           CAST("Timepoint Stop Longitude" AS DOUBLE)     AS timepoint_stop_longitude,
           CAST("Next Timepoint Stop ID" AS INTEGER)      AS next_timepoint_stop_id,
           "Next Timepoint Stop Name"                     AS next_timepoint_stop_name,
           CAST("Next Timepoint Stop Latitude" AS DOUBLE) AS next_timepoint_stop_latitude,
           CAST("Next Timepoint Stop Longitude" AS DOUBLE) AS next_timepoint_stop_longitude,
           CAST("Road Distance" AS DOUBLE)                AS road_distance,
           CAST("Average Travel Time" AS DOUBLE)          AS average_travel_time,
           CAST("Average Road Speed" AS DOUBLE)           AS average_road_speed,
           CAST("Bus Trip Count" AS INTEGER)              AS bus_trip_count,
           "Timepoint Stop Georeference"                  AS timepoint_stop_georeference,
           "Next Timepoint Stop Georeference"             AS next_timepoint_stop_georeference,
           '{file_name}'                                  AS source_file
    FROM read_csv('{raw(file_name)}', header = true, all_varchar = true)
    """


n = write_table("raw.bus_2025_present", bus_select(BUS_2025_FILE), "raw_parquet", "bus_2025_present")
require("bus_2025_present", n, EXPECTED_RAW_ROWS["bus_2025_present"])
n = write_table("raw.bus_2023_2024", bus_select(BUS_HIST_FILE), "raw_parquet", "bus_2023_2024")
require("bus_2023_2024", n, EXPECTED_RAW_ROWS["bus_2023_2024"])

# ---- Permits ---------------------------------------------------------------
# RULE (permits, source columns stay text): the notebooks read this file with
#   every column as a string on purpose, because the date columns are text and
#   include junk back to 1999. All 39 source columns are kept as text.
# RULE (permits, dates): IssuedWorkStartDate / IssuedWorkEndDate are parsed
#   from 'MM/dd/yyyy hh:mm:ss a' into work_start_date / work_end_date. A value
#   that does not parse becomes null. The original text columns are kept.
# RULE (permits, location): WKT 'POINT (x y)' is parsed into x_ft and y_ft
#   (NY State Plane feet, EPSG:2263) with the Week 6 expression: strip capital
#   letters and brackets, split on the space. Null when WKT is empty or is not
#   a point (most WKT values are LINESTRINGs).
# RULE (permits, embedded line breaks): 6,486 permit records have a line break
#   inside a quoted comment field. This copy reads them correctly as ONE record
#   each, so it has 3,952,462 rows. Spark's default CSV reader (used in Weeks 5
#   to 7) reads line by line, so it saw 3,959,124 "rows": it cut each of those
#   records into pieces and lost every column after the break, including WKT.
#   embedded_line_breaks counts the breaks in each record so that
#   rows + SUM(embedded_line_breaks) = 3,959,124, the number Spark reported.
PERMIT_COLUMNS = [d[0] for d in con.execute(
    f"SELECT * FROM read_csv('{raw(PERMITS_FILE)}', header = true, all_varchar = true) LIMIT 0").description]


def snake(name):
    """PermitSeriesShortDesc -> permit_series_short_desc, WKT -> wkt, OFTCode -> oft_code."""
    out = ""
    for i, ch in enumerate(name):
        nxt = name[i + 1] if i + 1 < len(name) else ""
        if ch.isupper() and i > 0 and (name[i - 1].islower() or (nxt.islower() and name[i - 1].isupper())):
            out += "_"
        out += ch.lower()
    return out


permit_text_cols = ",\n           ".join(f'"{c}" AS {snake(c)}' for c in PERMIT_COLUMNS)
line_break_count = " + ".join(
    f"""len(coalesce("{c}", '')) - len(replace(coalesce("{c}", ''), chr(10), ''))""" for c in PERMIT_COLUMNS)
WKT_XY = "string_split(trim(regexp_replace(\"WKT\", '[A-Z()]', '', 'g')), ' ')"

n = write_table("raw.permits", f"""
    SELECT {permit_text_cols},
           CAST(try_strptime("IssuedWorkStartDate", '{DATETIME_FMT}') AS DATE) AS work_start_date,
           CAST(try_strptime("IssuedWorkEndDate",   '{DATETIME_FMT}') AS DATE) AS work_end_date,
           CASE WHEN "WKT" LIKE 'POINT (%' THEN TRY_CAST({WKT_XY}[1] AS DOUBLE) END AS x_ft,
           CASE WHEN "WKT" LIKE 'POINT (%' THEN TRY_CAST({WKT_XY}[2] AS DOUBLE) END AS y_ft,
           CAST({line_break_count} AS INTEGER) AS embedded_line_breaks
    FROM read_csv('{raw(PERMITS_FILE)}', header = true, all_varchar = true)
    """, "raw_parquet", "permits")
physical_lines = n + con.execute(
    f"SELECT SUM(embedded_line_breaks) FROM read_parquet('{table_path('raw_parquet', 'permits')}')").fetchall()[0][0]
summary["rows"]["raw.permits_physical_lines"] = physical_lines
require("permits (physical lines)", physical_lines, EXPECTED_RAW_ROWS["permits_physical_lines"])

# ---- DSNY ------------------------------------------------------------------
# RULE (DSNY): one row per sanitation section polygon, current schedule only.
#   Text stays text, the id and the two shape measures become numbers.
n = write_table("raw.dsny_frequencies", f"""
    SELECT "DISTRICT"                    AS district,
           "SECTION"                     AS section,
           "FREQUENCY"                   AS frequency,
           "SCHEDULECODE"                AS schedule_code,
           "FREQ_REFUSE"                 AS freq_refuse,
           "FREQ_RECYCLING"              AS freq_recycling,
           "FREQ_ORGANICS"               AS freq_organics,
           "FREQ_BULK"                   AS freq_bulk,
           CAST("ObjectID" AS INTEGER)   AS object_id,
           CAST("SHAPE_Area" AS DOUBLE)  AS shape_area,
           CAST("SHAPE_Length" AS DOUBLE) AS shape_length,
           "multipolygon"                AS multipolygon
    FROM read_csv('{raw(DSNY_FILE)}', header = true, all_varchar = true)
    """, "raw_parquet", "dsny_frequencies")
require("dsny_frequencies", n, EXPECTED_RAW_ROWS["dsny_frequencies"])

# ---- FloodNet events -------------------------------------------------------
# RULE (flood events, multi-line fields): the two time-series columns are long
#   quoted lists that span lines, so the file must be read as quoted multi-line
#   CSV (the notebooks use multiLine=True). They are kept as text.
# RULE (flood events, time zone): FloodNet times are GMT. flood_start_gmt and
#   flood_end_gmt are the parsed GMT clock times. flood_date_ny is the start
#   time converted to America/New_York and then cut to a date, because a storm
#   at 9pm in New York is already "tomorrow" in GMT.
n = write_table("raw.flood_events", f"""
    SELECT "Sensor Name"                                   AS sensor_name,
           "Sensor ID"                                     AS sensor_id,
           "Flood Start Datetime (GMT)"                    AS flood_start_text,
           "Flood End Datetime (GMT)"                      AS flood_end_text,
           try_strptime("Flood Start Datetime (GMT)", '{DATETIME_FMT}') AS flood_start_gmt,
           try_strptime("Flood End Datetime (GMT)",   '{DATETIME_FMT}') AS flood_end_gmt,
           CAST(timezone('America/New_York',
                         timezone('UTC', try_strptime("Flood Start Datetime (GMT)", '{DATETIME_FMT}'))) AS DATE)
                                                           AS flood_date_ny,
           CAST("Maximum Flood Depth (inches)" AS DOUBLE)  AS max_flood_depth_in,
           CAST("Time to Maximum Flood Depth (minutes)" AS DOUBLE) AS time_to_max_depth_min,
           CAST("Time to Drain From Peak (minutes)" AS DOUBLE)     AS time_to_drain_min,
           CAST("Total Duration (minutes)" AS DOUBLE)      AS total_duration_min,
           CAST("Duration of Flooding Greater Than 4 Inches (minutes)" AS DOUBLE)  AS duration_over_4in_min,
           CAST("Duration of Flooding Greater Than 12 Inches (minutes)" AS DOUBLE) AS duration_over_12in_min,
           CAST("Duration of Flooding Greater Than 24 Inches (minutes)" AS DOUBLE) AS duration_over_24in_min,
           "Time Series Depth Values (inches)"             AS depth_values_in_text,
           "Time Series Depth Timestamps (seconds)"        AS depth_timestamps_sec_text
    FROM read_csv('{raw(FLOOD_EVENTS_FILE)}', header = true, all_varchar = true)
    """, "raw_parquet", "flood_events")
require("flood_events", n, EXPECTED_RAW_ROWS["flood_events"])

# ---- FloodNet sensors ------------------------------------------------------
# RULE (sensors): codes that look like numbers (zipcode, community board,
#   census tract) stay text because they are labels, not quantities.
#   tidally_influenced stays 'Yes' / 'No' exactly as published.
n = write_table("raw.flood_sensors", f"""
    SELECT "Sensor Name"                 AS sensor_name,
           "Sensor ID"                   AS sensor_id,
           CAST(try_strptime("Date Installed", '{DATE_FMT}') AS DATE) AS date_installed,
           "Tidally Influenced"          AS tidally_influenced,
           CAST(try_strptime("Date Removed", '{DATE_FMT}') AS DATE)   AS date_removed,
           "Street Name"                 AS street_name,
           "Borough"                     AS borough,
           "Zipcode"                     AS zipcode,
           "CommunityBoard"              AS community_board,
           "Council District"            AS council_district,
           "Census Tract 2020"           AS census_tract_2020,
           "NTA"                         AS nta,
           CAST("Latitude" AS DOUBLE)    AS latitude,
           CAST("Longitude" AS DOUBLE)   AS longitude,
           CAST("Sensor Ground Height Above Local Low Point (inches)" AS DOUBLE) AS sensor_ground_height_in,
           "Sensor Location"             AS sensor_location
    FROM read_csv('{raw(FLOOD_SENSORS_FILE)}', header = true, all_varchar = true)
    """, "raw_parquet", "flood_sensors")
require("flood_sensors", n, EXPECTED_RAW_ROWS["flood_sensors"])

# ---- NOAA daily weather ----------------------------------------------------
# RULE (NOAA): one row per station per day. DATE is a real date here.
#   Units as published: prcp, snow, snwd in inches, awnd in mph, temps in F.
n = write_table("raw.noaa_weather", f"""
    SELECT "STATION"               AS station,
           "NAME"                  AS name,
           CAST("DATE" AS DATE)    AS date,
           CAST("AWND" AS DOUBLE)  AS awnd,
           CAST("PRCP" AS DOUBLE)  AS prcp,
           CAST("SNOW" AS DOUBLE)  AS snow,
           CAST("SNWD" AS DOUBLE)  AS snwd,
           CAST("TMAX" AS INTEGER) AS tmax,
           CAST("TMIN" AS INTEGER) AS tmin
    FROM read_csv('{raw(NOAA_FILE)}', header = true, all_varchar = true)
    """, "raw_parquet", "noaa_weather")
require("noaa_weather", n, EXPECTED_RAW_ROWS["noaa_weather"])

# ---- Stop lookup (derived in Week 6, not a download) -----------------------
# RULE (stop lookup): copied as is. Each bus stop was placed in a DSNY section
#   by point-in-polygon in the Week 6 notebook, and its latitude / longitude
#   was converted to NY State Plane feet. Stops outside every zone have null
#   DSNY columns. This script does not recompute it.
n = write_table("stop_lookup", f"""
    SELECT CAST(stop_id AS INTEGER) AS stop_id,
           CAST(lat AS DOUBLE)      AS lat,
           CAST(lon AS DOUBLE)      AS lon,
           CAST(x_ft AS DOUBLE)     AS x_ft,
           CAST(y_ft AS DOUBLE)     AS y_ft,
           dsny_district, dsny_section, schedule_code, freq_refuse, freq_recycling
    FROM read_csv('{raw(STOP_LOOKUP_FILE)}', header = true, all_varchar = true)
    """, "stop_lookup")
require("stop_lookup", n, EXPECTED_RAW_ROWS["stop_lookup"])

# ============================================================================
# STEP 2. bus_all: the main analysis table. Both bus files stacked,
#         Jan 2023 through Aug 2026, partitioned by year. No rows dropped.
# ============================================================================
print("STEP 2  bus_all")

# RULE (reliable): a row is reliable when it is built on at least 5 bus trips,
#   has a speed above 0 mph and covers at least 0.05 miles. Rows with few
#   trips are noisy, 0 mph rows are errors, and segments under 0.05 miles are
#   terminal loops with impossible speeds. Rows are FLAGGED, not removed.
# RULE (is_sunday): DSNY does not collect on Sunday, so pickup comparisons
#   leave Sundays out. Flagged, not removed.
# RULE (DSNY join): left join to the stop lookup on the START stop of the
#   segment, so every bus row is kept. Rows whose stop is outside every DSNY
#   zone get null DSNY columns. x_ft / y_ft are the start stop and
#   next_x_ft / next_y_ft the next stop, in NY State Plane feet.
# RULE (pickup_day): true when the zone's refuse days (for example 'Mon, Thu')
#   contain the first three letters of the row's day of week. Null when the
#   stop has no DSNY zone.
# RULE (time_band): five fixed bands by hour of day.
# RULE (month_start): first day of the row's month, built from year and month
#   (never from the raw Timestamp text).
write_table("bus_all", f"""
    SELECT b.month, b.timestamp_text, b.day_of_week, b.hour_of_day,
           b.route_id, b.direction, b.borough, b.route_type, b.stop_order,
           b.timepoint_stop_id, b.timepoint_stop_name,
           b.timepoint_stop_latitude, b.timepoint_stop_longitude,
           b.next_timepoint_stop_id, b.next_timepoint_stop_name,
           b.next_timepoint_stop_latitude, b.next_timepoint_stop_longitude,
           b.road_distance, b.average_travel_time, b.average_road_speed, b.bus_trip_count,
           b.source_file,
           (b.bus_trip_count >= 5 AND b.average_road_speed > 0 AND b.road_distance >= 0.05) AS reliable,
           (b.day_of_week = 'Sunday')                                   AS is_sunday,
           s.dsny_district, s.dsny_section, s.schedule_code, s.freq_refuse, s.freq_recycling,
           s.x_ft, s.y_ft,
           n.x_ft AS next_x_ft, n.y_ft AS next_y_ft,
           instr(s.freq_refuse, substr(b.day_of_week, 1, 3)) > 0        AS pickup_day,
           CASE WHEN b.hour_of_day BETWEEN 6 AND 9   THEN '1 AM rush (6-9)'
                WHEN b.hour_of_day BETWEEN 10 AND 13 THEN '2 Midday (10-13)'
                WHEN b.hour_of_day BETWEEN 14 AND 17 THEN '3 Afternoon (14-17)'
                WHEN b.hour_of_day BETWEEN 18 AND 21 THEN '4 Evening (18-21)'
                ELSE '5 Overnight (22-5)' END                           AS time_band,
           make_date(b.year, b.month, 1)                                AS month_start,
           b.year
    FROM (SELECT * FROM read_parquet('{table_path('raw_parquet', 'bus_2025_present')}')
          UNION ALL
          SELECT * FROM read_parquet('{table_path('raw_parquet', 'bus_2023_2024')}')) b
    LEFT JOIN read_parquet('{table_path('stop_lookup')}') s ON b.timepoint_stop_id = s.stop_id
    LEFT JOIN read_parquet('{table_path('stop_lookup')}') n ON b.next_timepoint_stop_id = n.stop_id
    """, "bus_all", partition_by="year")
require("bus_all", summary["rows"]["bus_all"],
        EXPECTED_RAW_ROWS["bus_2025_present"] + EXPECTED_RAW_ROWS["bus_2023_2024"])

# ============================================================================
# STEP 3. bus_clean: the same rows as the notebooks' bus_clean view.
# ============================================================================
print("STEP 3  bus_clean")

# RULE (bus_clean): bus_all rows from 2025 onward that are reliable, are not a
#   Sunday and whose start stop sits inside a DSNY zone (freq_refuse not null).
#   Column names match the Week 6 / Week 7 bus_clean view so notebook SQL runs
#   unchanged. Must come out at exactly 7,144,083 rows.
write_table("bus_clean", f"""
    SELECT CAST(year AS INTEGER) AS year,
           month, day_of_week, hour_of_day, route_id, direction, route_type, borough,
           stop_order,
           timepoint_stop_id        AS stop_id,
           next_timepoint_stop_id   AS next_stop_id,
           timepoint_stop_name      AS stop_name,
           next_timepoint_stop_name AS next_stop_name,
           average_road_speed       AS speed_mph,
           bus_trip_count           AS trips,
           dsny_section, freq_refuse, pickup_day, time_band, month_start
    FROM read_parquet('{table_path('bus_all')[:-9]}*/*.parquet', hive_partitioning = true)
    WHERE year >= 2025
      AND reliable
      AND NOT is_sunday
      AND freq_refuse IS NOT NULL
    """, "bus_clean")
require("bus_clean", summary["rows"]["bus_clean"], 7_144_083)

# ============================================================================
# STEP 4. roadway_permits and flood_days.
# ============================================================================
print("STEP 4  roadway_permits, flood_days")

# RULE (roadway_permits): only the two permit series that mean work in the
#   roadway itself (street opening, DOT in-house paving and milling). The
#   location must be a WKT point with positive State Plane coordinates, both
#   work dates must parse, the end must not be before the start, and the
#   permit can be at most 366 days long (longer ones are blanket permits or
#   date errors). One row per permit record with work_start and work_end.
#   NOT limited to a date window and NOT exploded to months. The notebooks
#   do that so each analysis can pick its own window.
# RULE (roadway_permits, lost_in_csv_line_read): true for permits whose raw
#   record has a line break inside a comment field. Spark's line-by-line CSV
#   read in Weeks 6 and 7 lost the WKT of those records, so they were never in
#   the notebook results. They are valid permits and are kept here. Filter on
#   NOT lost_in_csv_line_read to reproduce the Week 6 and Week 7 numbers.
write_table("roadway_permits", f"""
    SELECT permit_number,
           permit_series_short_desc AS permit_series,
           permit_type_desc,
           borough_name,
           on_street_name,
           work_start_date          AS work_start,
           work_end_date            AS work_end,
           x_ft, y_ft,
           (embedded_line_breaks > 0) AS lost_in_csv_line_read
    FROM read_parquet('{table_path('raw_parquet', 'permits')}')
    WHERE permit_series_short_desc IN ('STREET OPENING PERMIT', 'DOT IN-HOUSE PAVING AND MILLING')
      AND wkt LIKE 'POINT (%'
      AND work_start_date IS NOT NULL AND work_end_date IS NOT NULL
      AND work_end_date >= work_start_date
      AND date_diff('day', work_start_date, work_end_date) <= 366
      AND x_ft > 0 AND y_ft > 0
    """, "roadway_permits")

# NEW OUTPUT (added Nov 11, 2026 for the construction re-run. No existing rule
# or table above was changed).
# RULE (roadway_permit_lines): most roadway permits give their location as a
#   line along the street (WKT LINESTRING or MULTILINESTRING), not a point, and
#   roadway_permits above keeps points only. This table holds the line permits
#   under the SAME conditions as roadway_permits (same two permit series, both
#   dates parse, end not before start, at most 366 days long, positive State
#   Plane coordinates). Each line is cut into its straight pieces, so one row
#   is one straight piece from (x1_ft, y1_ft) to (x2_ft, y2_ft). A permit with
#   a three-vertex line has two rows. part_no numbers the separate lines of a
#   MULTILINESTRING so that pieces never join two different lines.
#   MULTIPOINT permits (about 52,000) are in neither table.
write_table("roadway_permit_lines", f"""
    WITH src AS (
        SELECT permit_number,
               permit_series_short_desc AS permit_series,
               work_start_date          AS work_start,
               work_end_date            AS work_end,
               wkt
        FROM read_parquet('{table_path('raw_parquet', 'permits')}')
        WHERE permit_series_short_desc IN ('STREET OPENING PERMIT', 'DOT IN-HOUSE PAVING AND MILLING')
          AND (wkt LIKE 'LINESTRING (%' OR wkt LIKE 'MULTILINESTRING (%')
          AND work_start_date IS NOT NULL AND work_end_date IS NOT NULL
          AND work_end_date >= work_start_date
          AND date_diff('day', work_start_date, work_end_date) <= 366
    ),
    parts AS (   -- one row per separate line: the text inside each innermost bracket pair
        SELECT s.permit_number, s.permit_series, s.work_start, s.work_end, p.part_no,
               list_transform(string_split(p.part, ','), lambda v: string_split(trim(v), ' ')) AS pts
        FROM src s, unnest(regexp_extract_all(s.wkt, '\\(([^()]+)\\)', 1)) WITH ORDINALITY AS p(part, part_no)
    ),
    pieces AS (  -- one row per pair of consecutive vertices
        SELECT permit_number, permit_series, work_start, work_end,
               CAST(part_no AS INTEGER) AS part_no,
               CAST(i AS INTEGER)       AS piece_no,
               TRY_CAST(pts[i][1] AS DOUBLE)     AS x1_ft,
               TRY_CAST(pts[i][2] AS DOUBLE)     AS y1_ft,
               TRY_CAST(pts[i + 1][1] AS DOUBLE) AS x2_ft,
               TRY_CAST(pts[i + 1][2] AS DOUBLE) AS y2_ft
        FROM parts, unnest(range(1, len(pts))) AS t(i)
    )
    SELECT * FROM pieces
    WHERE x1_ft > 0 AND y1_ft > 0 AND x2_ft > 0 AND y2_ft > 0
    """, "roadway_permit_lines")

# RULE (flood_days, non-tidal only): tidal sensors flood on dry days with the
#   tide, so only sensors with tidally_influenced = 'No' are kept for rain
#   analysis.
# RULE (flood_days, nearest station): each sensor is paired with the closest
#   of the three NOAA stations using (lat diff)^2 + ((lon diff) * 0.76)^2.
#   The 0.76 is cos(latitude of NYC), which makes a degree of longitude count
#   for its real east-west distance.
# RULE (flood_days, date): flood_date is the New York calendar date of the
#   flood start (see the time zone rule in Step 1).
write_table("flood_days", f"""
    WITH stations AS (
        SELECT * FROM (VALUES
            ('USW00094728', 40.77898, -73.96925),   -- Central Park
            ('USW00014732', 40.77945, -73.88027),   -- LaGuardia
            ('USW00094789', 40.63915, -73.76390)    -- JFK
        ) AS t(station, st_lat, st_lon)
    ),
    sensor_station AS (
        SELECT sensor_id, borough, nta, street_name, station
        FROM (
            SELECT s.sensor_id, s.borough, s.nta, s.street_name, st.station,
                   ROW_NUMBER() OVER (PARTITION BY s.sensor_id
                                      ORDER BY POW(s.latitude - st.st_lat, 2)
                                             + POW((s.longitude - st.st_lon) * 0.76, 2)) AS rn
            FROM read_parquet('{table_path('raw_parquet', 'flood_sensors')}') s
            CROSS JOIN stations st
            WHERE s.tidally_influenced = 'No' AND s.latitude IS NOT NULL
        ) ranked
        WHERE rn = 1
    )
    SELECT e.sensor_id, ss.borough, ss.nta, ss.street_name, ss.station,
           e.flood_date_ny      AS flood_date,
           e.max_flood_depth_in AS max_depth_in,
           e.total_duration_min AS duration_min
    FROM read_parquet('{table_path('raw_parquet', 'flood_events')}') e
    JOIN sensor_station ss ON e.sensor_id = ss.sensor_id
    """, "flood_days")

# ----------------------------------------------------------------------------
# Finish: record counts and timings, remove the scratch folder.
# ----------------------------------------------------------------------------
con.close()
shutil.rmtree(TMP_DIR, ignore_errors=True)
summary["total_seconds"] = round(time.time() - build_start, 1)
summary["built_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
summary["parquet_writer"] = f"DuckDB {duckdb.__version__}"
with open(os.path.join(CLEAN_DIR, "build_summary.json"), "w", encoding="utf-8") as f:
    json.dump(summary, f, indent=2)
print(f"DONE in {summary['total_seconds']}s. Now run: python clean\\validate_clean_data.py")
