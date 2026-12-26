"""
build_taxi_data.py
CUS 681 semester project (Adam Nash): What slows NYC traffic?

Downloads the NYC TLC trip records and turns them into clean Parquet tables.
This is the ONE place where taxi data is downloaded and cleaned. Notebooks only
read the tables it writes.

    raw downloads   ->  <data folder>\\taxi_raw\\           (never edited afterwards)
    clean tables    ->  <data folder>\\clean\\taxi\\trips\\      one row per trip
                        <data folder>\\clean\\taxi\\zone_hour\\  one row per service x date x hour x pickup zone
                        <data folder>\\clean\\taxi\\zones\\      one row per taxi zone
    summary         ->  <data folder>\\clean\\build_summary_taxi.json

Run:   python clean\\build_taxi_data.py
Re-running skips files that are already downloaded and rebuilds the clean tables.
Add --skip-download to rebuild from the files already on disk.

Parquet is written with DuckDB because Spark on this laptop cannot write Parquet
(no Hadoop winutils). It does not touch the raw CSVs or any other clean table.

Source: NYC Taxi and Limousine Commission trip record data,
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
"""

import datetime as dt
import glob
import json
import os
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import duckdb
import requests

T0 = time.time()
CLEAN_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.dirname(CLEAN_DIR)
RAW_DIR = os.path.join(DATA_DIR, "taxi_raw")
ZONE_SHAPE_DIR = os.path.join(RAW_DIR, "taxi_zones_shapefile")
OUT_DIR = os.path.join(CLEAN_DIR, "taxi")
BASE = "https://d37ci6vzurychx.cloudfront.net"
SKIP_DOWNLOAD = "--skip-download" in sys.argv

summary = {"started": dt.datetime.now().isoformat(timespec="seconds"), "duckdb_version": duckdb.__version__,
           "downloads": {}, "files": {}, "tables": {}, "seconds": {}}


def log(msg):
    print(f"[{time.time() - T0:7.0f}s] {msg}", flush=True)


def p(path):
    """DuckDB wants forward slashes."""
    return path.replace("\\", "/")


# ---------------------------------------------------------------------------
# STEP 1. Which files.
# Yellow taxi: every month from Jan 2023 to the newest month TLC has published.
# High Volume FHV (Uber and Lyft): Jan to Aug 2024 and Jan to Aug 2025 only.
# These are the same 16 months the bus congestion pricing test uses. Each
# FHVHV file is about 0.5 GB, so the other months are left out on purpose.
# ---------------------------------------------------------------------------
today = dt.date.today()
YELLOW_MONTHS = [(y, m) for y in range(2023, today.year + 1) for m in range(1, 13) if (y, m) <= (today.year, today.month)]
FHVHV_MONTHS = [(y, m) for y in (2024, 2025) for m in range(1, 9)]

wanted = {"taxi_zone_lookup.csv": f"{BASE}/misc/taxi_zone_lookup.csv",
          "taxi_zones.zip": f"{BASE}/misc/taxi_zones.zip"}
for y, m in YELLOW_MONTHS:
    wanted[f"yellow_tripdata_{y}-{m:02d}.parquet"] = f"{BASE}/trip-data/yellow_tripdata_{y}-{m:02d}.parquet"
for y, m in FHVHV_MONTHS:
    wanted[f"fhvhv_tripdata_{y}-{m:02d}.parquet"] = f"{BASE}/trip-data/fhvhv_tripdata_{y}-{m:02d}.parquet"


def download(item):
    """Download one file to taxi_raw. A file that is already there with the
    size the server reports is skipped. A month TLC has not published yet
    answers 403 or 404 and is recorded as not published, not as an error."""
    name, url = item
    out = os.path.join(RAW_DIR, name)
    try:
        head = requests.head(url, timeout=60)
        if head.status_code in (403, 404):
            return name, {"status": "not published", "http": head.status_code}
        size = int(head.headers.get("Content-Length", 0))
        if os.path.exists(out) and os.path.getsize(out) == size:
            return name, {"status": "already on disk", "bytes": size}
        t = time.time()
        with requests.get(url, stream=True, timeout=120) as r:
            r.raise_for_status()
            with open(out + ".part", "wb") as f:
                for chunk in r.iter_content(chunk_size=4 * 1024 * 1024):
                    f.write(chunk)
        if os.path.getsize(out + ".part") != size:
            os.remove(out + ".part")
            return name, {"status": "FAILED", "error": "size does not match the server"}
        os.replace(out + ".part", out)
        log(f"downloaded {name}  {size / 1e6:,.0f} MB in {time.time() - t:.0f}s")
        return name, {"status": "downloaded", "bytes": size, "seconds": round(time.time() - t, 1)}
    except Exception as e:  # network trouble: report it, do not guess another URL
        return name, {"status": "FAILED", "error": str(e)[:200]}


os.makedirs(RAW_DIR, exist_ok=True)
if not SKIP_DOWNLOAD:
    t = time.time()
    log(f"STEP 1. Checking {len(wanted)} files against {BASE}")
    with ThreadPoolExecutor(max_workers=4) as pool:   # 4 downloads at a time
        for name, res in pool.map(download, wanted.items()):
            summary["downloads"][name] = res
    failed = [n for n, r in summary["downloads"].items() if r["status"] == "FAILED"]
    if failed:
        log(f"FAILED downloads: {failed}. Stopping. Run again to retry.")
        sys.exit(1)
    summary["seconds"]["download"] = round(time.time() - t, 1)

raw_files = sorted(glob.glob(os.path.join(RAW_DIR, "*_tripdata_*.parquet")))
summary["raw_bytes"] = sum(os.path.getsize(f) for f in raw_files)
log(f"{len(raw_files)} trip files on disk, {summary['raw_bytes'] / 1e9:.2f} GB")

con = duckdb.connect()
# The TLC timestamps are local New York clock time stored without a zone.
# Keeping the session in UTC makes sure DuckDB never shifts them.
con.execute("SET TimeZone = 'UTC'")
con.execute("SET preserve_insertion_order = false")   # lets the big files stream with less memory

# ---------------------------------------------------------------------------
# STEP 2. clean\taxi\trips: one normalized Parquet file per raw file.
# The two services, and different months of the same service, do not share one
# schema (column names, letter case, cbd_congestion_fee only from 2025). So
# each file is read on its own, the columns are found by name and CAST
# explicitly, and every output file has the same columns and types.
#
# Output columns:
#   pickup_ts, dropoff_ts  local New York time as published
#   pu_zone, do_zone       TLC taxi zone ids (1 to 263, 264 and 265 = unknown)
#   trip_miles             yellow: trip_distance (taximeter). fhvhv: trip_miles
#   duration_min           dropoff minus pickup, in minutes
#   mph                    trip_miles / (duration_min / 60)
#   cbd_fee                cbd_congestion_fee. NULL in files before 2025
#   service, year          folder names (service=yellow|fhvhv, year=YYYY)
#
# Rows kept (each rule is counted in build_summary_taxi.json, in this order):
#   T1  pickup date is inside the file's month (the files carry stray trips
#       stamped with other months and years, for example 2002 or 2009)
#   T2  duration is 1 to 180 minutes
#   T3  distance is 0.1 to 50 miles
#   T4  speed is 1 to 60 mph
# A row with a missing value in any of these fails that rule.
# ---------------------------------------------------------------------------
COLUMN_NAMES = {   # lower-case raw name -> our name, per service
    "yellow": {"tpep_pickup_datetime": "pickup", "tpep_dropoff_datetime": "dropoff", "pulocationid": "pu",
               "dolocationid": "do", "trip_distance": "miles", "cbd_congestion_fee": "fee"},
    "fhvhv": {"pickup_datetime": "pickup", "dropoff_datetime": "dropoff", "pulocationid": "pu",
              "dolocationid": "do", "trip_miles": "miles", "cbd_congestion_fee": "fee"},
}

t = time.time()
log("STEP 2. Normalizing trip files")
for f in raw_files:
    base = os.path.basename(f)
    service = base.split("_")[0]
    year, month = int(base[-15:-11]), int(base[-10:-8])
    month_start = dt.date(year, month, 1)
    next_month = dt.date(year + (month == 12), month % 12 + 1, 1)

    # Find this file's columns by name, ignoring letter case.
    raw_cols = {r[0].lower(): r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{p(f)}')").fetchall()}
    col = {ours: raw_cols[raw] for raw, ours in COLUMN_NAMES[service].items() if raw in raw_cols}
    missing = [c for c in ("pickup", "dropoff", "pu", "do", "miles") if c not in col]
    if missing:
        log(f"STOP: {base} has no column for {missing}. Columns: {sorted(raw_cols.values())}")
        sys.exit(1)
    fee = f'CAST("{col["fee"]}" AS FLOAT)' if "fee" in col else "CAST(NULL AS FLOAT)"

    typed = f"""
        SELECT CAST("{col['pickup']}"  AS TIMESTAMP) AS pickup_ts,
               CAST("{col['dropoff']}" AS TIMESTAMP) AS dropoff_ts,
               CAST("{col['pu']}" AS SMALLINT)       AS pu_zone,
               CAST("{col['do']}" AS SMALLINT)       AS do_zone,
               CAST("{col['miles']}" AS DOUBLE)      AS trip_miles,
               {fee}                                 AS cbd_fee
        FROM read_parquet('{p(f)}')"""
    calc = f"""
        SELECT *, date_diff('second', pickup_ts, dropoff_ts) / 60.0 AS duration_min,
               CASE WHEN date_diff('second', pickup_ts, dropoff_ts) > 0
                    THEN trip_miles / (date_diff('second', pickup_ts, dropoff_ts) / 3600.0) END AS mph
        FROM ({typed})"""
    T1 = f"(pickup_ts >= DATE '{month_start}' AND pickup_ts < DATE '{next_month}')"   # rule T1
    T2 = "(duration_min BETWEEN 1 AND 180)"                                           # rule T2
    T3 = "(trip_miles BETWEEN 0.1 AND 50)"                                            # rule T3
    T4 = "(mph BETWEEN 1 AND 60)"                                                     # rule T4
    ok = lambda rule: f"COALESCE({rule}, false)"

    # Count what each rule removes, in order, in one pass over the file.
    n = con.execute(f"""
        SELECT COUNT(*),
               COUNT(*) FILTER (NOT {ok(T1)}),
               COUNT(*) FILTER ({ok(T1)} AND NOT {ok(T2)}),
               COUNT(*) FILTER ({ok(T1)} AND {ok(T2)} AND NOT {ok(T3)}),
               COUNT(*) FILTER ({ok(T1)} AND {ok(T2)} AND {ok(T3)} AND NOT {ok(T4)}),
               COUNT(*) FILTER ({ok(T1)} AND {ok(T2)} AND {ok(T3)} AND {ok(T4)})
        FROM ({calc})""").fetchall()[0]

    out_dir = os.path.join(OUT_DIR, "trips", f"service={service}", f"year={year}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, f"{service}_{year}-{month:02d}.parquet")
    con.execute(f"""
        COPY (SELECT pickup_ts, dropoff_ts, pu_zone, do_zone,
                     CAST(trip_miles AS FLOAT) AS trip_miles, CAST(duration_min AS FLOAT) AS duration_min,
                     CAST(mph AS FLOAT) AS mph, cbd_fee
              FROM ({calc})
              WHERE {ok(T1)} AND {ok(T2)} AND {ok(T3)} AND {ok(T4)})
        TO '{p(out)}' (FORMAT parquet, COMPRESSION zstd)""")
    summary["files"][base] = {"service": service, "year": year, "month": month, "raw_rows": n[0],
                              "removed_T1_pickup_outside_file_month": n[1],
                              "removed_T2_duration_not_1_to_180_min": n[2],
                              "removed_T3_miles_not_0.1_to_50": n[3],
                              "removed_T4_mph_not_1_to_60": n[4],
                              "kept_rows": n[5], "has_cbd_fee_column": "fee" in col,
                              "raw_columns": len(raw_cols)}
    log(f"  {base}: {n[0]:,} raw, {n[5]:,} kept ({100 * n[5] / max(n[0], 1):.1f}%)")
summary["seconds"]["trips"] = round(time.time() - t, 1)

trips_glob = p(os.path.join(OUT_DIR, "trips", "**", "*.parquet"))
TRIPS = f"read_parquet('{trips_glob}', hive_partitioning = true, union_by_name = true)"

# Totals per service for the summary.
for service in ("yellow", "fhvhv"):
    fs = [v for v in summary["files"].values() if v["service"] == service]
    summary["tables"][f"trips_{service}"] = {
        "files": len(fs), "raw_rows": sum(v["raw_rows"] for v in fs), "kept_rows": sum(v["kept_rows"] for v in fs),
        **{k: sum(v[k] for v in fs) for k in ("removed_T1_pickup_outside_file_month",
                                              "removed_T2_duration_not_1_to_180_min",
                                              "removed_T3_miles_not_0.1_to_50", "removed_T4_mph_not_1_to_60")}}
summary["tables"]["trips"] = {"rows": sum(v["kept_rows"] for v in summary["files"].values()),
                              "raw_rows": sum(v["raw_rows"] for v in summary["files"].values())}

# ---------------------------------------------------------------------------
# STEP 3. clean\taxi\zone_hour: the pre-aggregated table most queries use.
# One row per service x date x hour x pickup zone.
#   trips, total_miles, total_min   sums over the trips that STARTED in that
#                                   zone and hour (the whole trip is counted
#                                   where it started, even if it left the zone)
#   mph                             total_miles / (total_min / 60), which is
#                                   the distance-weighted speed of those trips
#   trips_cbd_fee                   trips charged a congestion zone fee
#                                   (cbd_fee > 0). 0 before 2025
# ---------------------------------------------------------------------------
t = time.time()
log("STEP 3. zone_hour")
os.makedirs(os.path.join(OUT_DIR, "zone_hour"), exist_ok=True)
zone_hour_file = os.path.join(OUT_DIR, "zone_hour", "zone_hour.parquet")
con.execute(f"""
    COPY (SELECT service,
                 CAST(pickup_ts AS DATE)            AS date,
                 CAST(year(pickup_ts) AS INTEGER)   AS year,
                 CAST(month(pickup_ts) AS INTEGER)  AS month,
                 dayname(pickup_ts)                 AS day_of_week,
                 CAST(hour(pickup_ts) AS INTEGER)   AS hour,
                 pu_zone,
                 COUNT(*)                           AS trips,
                 SUM(CAST(trip_miles AS DOUBLE))    AS total_miles,
                 SUM(CAST(duration_min AS DOUBLE))  AS total_min,
                 SUM(CAST(trip_miles AS DOUBLE)) / (SUM(CAST(duration_min AS DOUBLE)) / 60.0) AS mph,
                 COUNT(*) FILTER (cbd_fee > 0)      AS trips_cbd_fee
          FROM {TRIPS}
          GROUP BY ALL
          ORDER BY service, date, hour, pu_zone)
    TO '{p(zone_hour_file)}' (FORMAT parquet, COMPRESSION zstd)""")
zh = con.execute(f"""SELECT COUNT(*), SUM(trips), MIN(date), MAX(date)
                     FROM read_parquet('{p(zone_hour_file)}')""").fetchall()[0]
summary["tables"]["zone_hour"] = {"rows": zh[0], "trips": int(zh[1]), "first_date": str(zh[2]), "last_date": str(zh[3])}
for service, n, d0, d1 in con.execute(f"""SELECT service, SUM(trips), MIN(date), MAX(date)
                                          FROM read_parquet('{p(zone_hour_file)}') GROUP BY 1""").fetchall():
    summary["tables"][f"trips_{service}"].update({"first_date": str(d0), "last_date": str(d1)})
summary["seconds"]["zone_hour"] = round(time.time() - t, 1)
log(f"  zone_hour: {zh[0]:,} rows covering {int(zh[1]):,} trips")

# ---------------------------------------------------------------------------
# STEP 4. clean\taxi\zones: one row per taxi zone.
# The lookup CSV gives the names. The shapefile gives the boundary in NY State
# Plane feet (EPSG:2263), the same coordinate system as the bus stops.
#   centroid_x_ft, centroid_y_ft   centroid in State Plane feet
#   centroid_lat, centroid_lon     the same point in latitude and longitude
#   geometry_wkt                   boundary as WKT in longitude/latitude
# Zones 264 (Unknown) and 265 (Outside of NYC) have no shape, so their
# geometry columns are NULL.
# ---------------------------------------------------------------------------
t = time.time()
log("STEP 4. zones")
import geopandas as gpd
import pandas as pd

os.makedirs(ZONE_SHAPE_DIR, exist_ok=True)
with zipfile.ZipFile(os.path.join(RAW_DIR, "taxi_zones.zip")) as z:
    members = [m for m in z.namelist() if not m.endswith("/")]
    for m in members:   # write each member flat into its own folder, ignoring any path inside the zip
        with open(os.path.join(ZONE_SHAPE_DIR, os.path.basename(m)), "wb") as fh:
            fh.write(z.read(m))
shp = glob.glob(os.path.join(ZONE_SHAPE_DIR, "*.shp"))[0]
shapes = gpd.read_file(shp)
if shapes.crs is None or shapes.crs.to_epsg() != 2263:
    log(f"STOP: the zone shapefile is not EPSG:2263 (found {shapes.crs}).")
    sys.exit(1)
lookup = pd.read_csv(os.path.join(RAW_DIR, "taxi_zone_lookup.csv"))

# Older copies of this shapefile repeat two LocationID values (56 and 103),
# while OBJECTID always runs 1 to 263 with no repeats. So the script checks
# both columns against the zone names in the lookup CSV, uses OBJECTID unless
# LocationID matches more names, and records what it found in the summary.
# (In the copy downloaded on Nov 11, 2026 both columns match all 263 names.)
shapes["OBJECTID"] = shapes["OBJECTID"].astype(int)
by_object = shapes.merge(lookup, left_on="OBJECTID", right_on="LocationID", how="left", suffixes=("", "_lookup"))
name_match_object = int((by_object["zone"] == by_object["Zone"]).sum())
by_location = shapes.merge(lookup, left_on="LocationID", right_on="LocationID", how="left", suffixes=("", "_lookup"))
name_match_location = int((by_location["zone"] == by_location["Zone"]).sum())
id_col = "OBJECTID" if name_match_object >= name_match_location else "LocationID"
dup_ids = sorted(int(x) for x in shapes["LocationID"][shapes["LocationID"].duplicated()].unique())
shapes["zone_id"] = shapes[id_col].astype(int)
if shapes["zone_id"].duplicated().any():      # several shapes for one id: merge them into one
    shapes = shapes.dissolve(by="zone_id", as_index=False)

centroid_ft = shapes.geometry.centroid
centroid_ll = gpd.GeoSeries(centroid_ft, crs=2263).to_crs(4326)
shapes_ll = shapes.to_crs(4326)
geo = pd.DataFrame({
    "zone_id": shapes["zone_id"].astype(int),
    "centroid_x_ft": centroid_ft.x.round(1), "centroid_y_ft": centroid_ft.y.round(1),
    "centroid_lat": centroid_ll.y.round(6), "centroid_lon": centroid_ll.x.round(6),
    "area_sq_mi": (shapes.geometry.area / 5280.0 ** 2).round(4),
    "geometry_wkt": shapes_ll.geometry.apply(lambda g: g.wkt if g is None else __import__("shapely").wkt.dumps(g, rounding_precision=6)),
})
zones = lookup.rename(columns={"LocationID": "zone_id", "Borough": "borough", "Zone": "zone_name"}).merge(geo, on="zone_id", how="left")
zones = zones[["zone_id", "borough", "zone_name", "service_zone", "centroid_x_ft", "centroid_y_ft",
               "centroid_lat", "centroid_lon", "area_sq_mi", "geometry_wkt"]]
os.makedirs(os.path.join(OUT_DIR, "zones"), exist_ok=True)
zones_file = os.path.join(OUT_DIR, "zones", "zones.parquet")
con.register("zones_df", zones)
con.execute(f"""
    COPY (SELECT CAST(zone_id AS SMALLINT) AS zone_id, borough, zone_name, service_zone,
                 centroid_x_ft, centroid_y_ft, centroid_lat, centroid_lon, area_sq_mi, geometry_wkt
          FROM zones_df ORDER BY zone_id)
    TO '{p(zones_file)}' (FORMAT parquet, COMPRESSION zstd)""")
summary["tables"]["zones"] = {"rows": len(zones), "with_shape": int(zones["geometry_wkt"].notna().sum()),
                              "zone_id_taken_from": id_col,
                              "shapefile_names_matching_lookup_by_OBJECTID": name_match_object,
                              "shapefile_names_matching_lookup_by_LocationID": name_match_location,
                              "shapefile_LocationID_values_repeated": dup_ids}
summary["seconds"]["zones"] = round(time.time() - t, 1)
log(f"  zones: {len(zones)} rows, {summary['tables']['zones']['with_shape']} with a shape, id from {id_col}")

# ---------------------------------------------------------------------------
# STEP 5. Sizes and the summary file.
# ---------------------------------------------------------------------------
def folder_bytes(folder):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(folder) for f in fs)


summary["clean_taxi_bytes"] = folder_bytes(OUT_DIR)
summary["taxi_raw_bytes"] = folder_bytes(RAW_DIR)
summary["seconds"]["total"] = round(time.time() - T0, 1)
summary["finished"] = dt.datetime.now().isoformat(timespec="seconds")
with open(os.path.join(CLEAN_DIR, "build_summary_taxi.json"), "w", encoding="utf-8") as fh:
    json.dump(summary, fh, indent=2)
log(f"DONE. {summary['tables']['trips']['rows']:,} clean trips from {summary['tables']['trips']['raw_rows']:,} raw. "
    f"clean\\taxi is {summary['clean_taxi_bytes'] / 1e9:.2f} GB, taxi_raw is {summary['taxi_raw_bytes'] / 1e9:.2f} GB.")
