# Clean data dictionary

CUS 681 semester project (Adam Nash): What slows NYC traffic?

Everything in this folder is produced by `build_clean_data.py` from the raw CSVs one folder up. The raw CSVs are never changed. `validate_clean_data.py` re-checks the project's known numbers against these tables and writes `VALIDATION_REPORT.md`.

- Parquet writer: DuckDB 2.0.0 (Spark cannot write Parquet on this laptop because it has no Hadoop winutils).
- Compression: zstd.
- Row counts below are from the build of Nov 11, 2026. The latest counts are always in `build_summary.json`.

## How a notebook loads a table in Spark

Spark on this laptop cannot list a folder of Parquet files (same missing winutils), so give it the file list. Put this once below the session cell:

```python
import glob, os

CLEAN_DIR = os.path.join(DATA_DIR, "clean")
# CLEAN_DIR = "/home/spark/work/data/clean"   # course Docker mount

def load_clean(*parts):
    """load_clean('bus_clean') or load_clean('raw_parquet', 'noaa_weather')"""
    folder = os.path.join(CLEAN_DIR, *parts)
    files = glob.glob(os.path.join(folder, "**", "*.parquet"), recursive=True)
    return spark.read.option("basePath", folder).parquet(*files)

bus_all         = load_clean("bus_all")                        # 21,350,170 rows
bus_clean       = load_clean("bus_clean")                      #  7,144,083 rows
roadway_permits = load_clean("roadway_permits")                #    242,363 rows
flood_days      = load_clean("flood_days")                     #      1,149 rows
stop_lookup     = load_clean("stop_lookup")                    #      3,874 rows
noaa_weather    = load_clean("raw_parquet", "noaa_weather")    #      4,155 rows
permits_raw     = load_clean("raw_parquet", "permits")         #  3,952,462 rows
dsny            = load_clean("raw_parquet", "dsny_frequencies")
flood_events    = load_clean("raw_parquet", "flood_events")
flood_sensors   = load_clean("raw_parquet", "flood_sensors")

for name, d in {"bus_all": bus_all, "bus_clean": bus_clean, "roadway_permits": roadway_permits,
                "flood_days": flood_days, "stop_lookup": stop_lookup, "noaa_weather": noaa_weather}.items():
    d.createOrReplaceTempView(name)

# The old project_data view (bus 2025 to 2026, raw) is now:
project_data = bus_all.where("source_file = 'mta_bus_speeds_2025_present.csv'")
```

Trip-weighted speed is always `SUM(speed * trips) / SUM(trips)`.

---

## Cleaning rules in one place

Each rule is also a comment in `build_clean_data.py` next to the code that applies it.

| # | Rule | Where it came from |
|---|---|---|
| R1 | Bus `Timestamp` is always the first of the month and does not match `Day of Week`. Kept as text (`timestamp_text`), never used as a date | Week 5 profiling |
| R2 | `reliable` = `bus_trip_count >= 5 AND average_road_speed > 0 AND road_distance >= 0.05` | Week 6 Query B |
| R3 | `is_sunday` = `day_of_week = 'Sunday'`. Sundays are left out of pickup comparisons | Week 6 bus_clean |
| R4 | Left join to the stop lookup on the start stop adds the DSNY zone. Stops outside every zone get nulls | Week 6 bus_clean |
| R5 | `pickup_day` = `instr(freq_refuse, substr(day_of_week, 1, 3)) > 0`, null when `freq_refuse` is null | Week 6 bus_clean |
| R6 | `time_band`: `1 AM rush (6-9)`, `2 Midday (10-13)`, `3 Afternoon (14-17)`, `4 Evening (18-21)`, else `5 Overnight (22-5)` | Week 6 bus_clean |
| R7 | `month_start` = `make_date(year, month, 1)` | Week 6 construction query |
| R8 | Permit dates are text `MM/dd/yyyy hh:mm:ss a`. Parsed to dates, null when they do not parse, original text kept | Week 6 roadway_permits |
| R9 | Permit `WKT` `POINT (x y)` is parsed to `x_ft`, `y_ft` (NY State Plane feet, EPSG:2263). Null when WKT is empty or not a point | Week 6 roadway_permits |
| R10 | Roadway permit = series is `STREET OPENING PERMIT` or `DOT IN-HOUSE PAVING AND MILLING`, WKT is a point, both dates parse, end >= start, at most 366 days long, `x_ft > 0` and `y_ft > 0` | Week 6 roadway_permits |
| R11 | FloodNet times are GMT. `flood_date_ny` is the start time converted to America/New_York, then the date | Week 6 flood_days |
| R12 | Rain analysis uses non-tidal sensors only (`tidally_influenced = 'No'`) | Week 6 flood_days |
| R13 | Each sensor is paired with the nearest of three NOAA stations by `(lat diff)^2 + ((lon diff) * 0.76)^2` | Week 6 flood_days |
| R14 | Permit records with a line break inside a quoted field are read as one record. `embedded_line_breaks` and `lost_in_csv_line_read` mark them (see the note under `raw_parquet\permits`) | New in this stage, flags only, nothing dropped |

---

## clean\bus_all

- **Path:** `clean\bus_all\year=2023 ... year=2026\` (partitioned by `year`)
- **Rows:** 21,350,170 (2023: 5,809,047, 2024: 5,847,050, 2025: 5,789,110, 2026: 3,904,963)
- **One row is:** the average speed between two consecutive timepoint stops for one route, direction, month, day of week and hour. Jan 2023 through Aug 2026.
- **Rules:** R1 to R7. No rows dropped. Both bus files stacked.
- Not carried over from the raw file: the two `georeference` text columns (they repeat latitude and longitude). They are still in `raw_parquet`.

| Column | Type | Meaning |
|---|---|---|
| year | int | Year of the month the row summarizes (partition column) |
| month | int | Month, 1 to 12 |
| timestamp_text | string | Raw `Timestamp`. First of the month as text. Not a real date (R1) |
| day_of_week | string | Monday to Sunday |
| hour_of_day | int | 0 to 23 |
| route_id | string | Bus route, for example B38 |
| direction | string | Direction of travel as published |
| borough | string | Bronx, Brooklyn, Manhattan, Queens, Staten Island or Other |
| route_type | string | Local, Limited, Express, SBS and so on |
| stop_order | int | Position of the start stop along the route |
| timepoint_stop_id | int | Start stop of the segment |
| timepoint_stop_name | string | Start stop name (null on a few thousand rows) |
| timepoint_stop_latitude, timepoint_stop_longitude | double | Start stop position |
| next_timepoint_stop_id | int | End stop of the segment |
| next_timepoint_stop_name | string | End stop name |
| next_timepoint_stop_latitude, next_timepoint_stop_longitude | double | End stop position |
| road_distance | double | Segment length in miles |
| average_travel_time | double | Average minutes to cover the segment |
| average_road_speed | double | Average speed in mph. The measure of traffic |
| bus_trip_count | int | Number of bus trips behind the average. The weight for every average |
| source_file | string | `mta_bus_speeds_2025_present.csv` or `mta_bus_speeds_2023_2024.csv` |
| reliable | boolean | R2. True on 18,593,217 rows |
| is_sunday | boolean | R3 |
| dsny_district, dsny_section, schedule_code | string | DSNY zone of the start stop (R4). Null on 538,483 rows whose stop is outside every zone |
| freq_refuse | string | Refuse pickup days of that zone, for example `Mon, Thu` |
| freq_recycling | string | Recycling pickup days of that zone |
| x_ft, y_ft | double | Start stop in NY State Plane feet (EPSG:2263). Null on 7,243 rows with a stop missing from the lookup |
| next_x_ft, next_y_ft | double | End stop in NY State Plane feet. Null on 7,480 rows |
| pickup_day | boolean | R5. Null when `freq_refuse` is null |
| time_band | string | R6 |
| month_start | date | R7 |

## clean\bus_clean

- **Path:** `clean\bus_clean\`
- **Rows:** 7,144,083 (2,853,076 pickup days, 4,291,007 non-pickup days)
- **One row is:** same as bus_all.
- **Rules:** `bus_all` where `year >= 2025 AND reliable AND NOT is_sunday AND freq_refuse IS NOT NULL`. Same rows and column names as the `bus_clean` view in the Week 6 and Week 7 notebooks, so their SQL runs unchanged.

| Column | Type | Meaning |
|---|---|---|
| year, month | int | Month the row summarizes |
| day_of_week | string | Monday to Saturday |
| hour_of_day | int | 0 to 23 |
| route_id, direction, route_type, borough | string | As in bus_all |
| stop_order | int | As in bus_all |
| stop_id | int | `timepoint_stop_id` |
| next_stop_id | int | `next_timepoint_stop_id` |
| stop_name, next_stop_name | string | Stop names |
| speed_mph | double | `average_road_speed` |
| trips | int | `bus_trip_count` |
| dsny_section | string | DSNY section of the start stop |
| freq_refuse | string | Refuse pickup days of that section |
| pickup_day | boolean | R5. Never null here |
| time_band | string | R6 |
| month_start | date | R7 |

## clean\roadway_permits

- **Path:** `clean\roadway_permits\`
- **Rows:** 242,363 (205,959 street opening, 36,404 paving and milling)
- **One row is:** one roadway work permit with a point location and valid work dates. Permit numbers are unique.
- **Rules:** R8, R9, R10, R14. Not limited to a date window and not exploded to months. The notebook does both.
- To reproduce the Week 6 and Week 7 numbers add `WHERE NOT lost_in_csv_line_read`.

| Column | Type | Meaning |
|---|---|---|
| permit_number | string | DOT permit number |
| permit_series | string | `STREET OPENING PERMIT` or `DOT IN-HOUSE PAVING AND MILLING` |
| permit_type_desc | string | Detailed work type |
| borough_name | string | Borough in capitals |
| on_street_name | string | Street the work is on |
| work_start | date | First permitted work day |
| work_end | date | Last permitted work day |
| x_ft, y_ft | double | Location in NY State Plane feet (EPSG:2263) |
| lost_in_csv_line_read | boolean | True on 112 permits that the notebooks never saw (R14) |

## clean\roadway_permit_lines

- **Path:** `clean\roadway_permit_lines\`
- **Rows:** 2,186,915 pieces from 1,266,903 permits (1,223,751 street opening, 43,152 paving and milling)
- **One row is:** one straight piece of a roadway permit whose location is a line along the street (WKT LINESTRING or MULTILINESTRING). A permit with a three-vertex line has two rows.
- **Rules:** same conditions as `roadway_permits` (R8, R10 without the point requirement), applied to line locations. Added Nov 11, 2026 for the construction re-run. A permit is in `roadway_permits` or here, never both. MULTIPOINT permits (about 52,000) are in neither.
- Load with `load_clean("roadway_permit_lines")`.

| Column | Type | Meaning |
|---|---|---|
| permit_number | string | DOT permit number |
| permit_series | string | `STREET OPENING PERMIT` or `DOT IN-HOUSE PAVING AND MILLING` |
| work_start, work_end | date | First and last permitted work day |
| part_no | int | Which line of a MULTILINESTRING (1 for a plain LINESTRING) |
| piece_no | int | Position of the piece along that line |
| x1_ft, y1_ft | double | Start of the piece, NY State Plane feet (EPSG:2263) |
| x2_ft, y2_ft | double | End of the piece |

## clean\flood_days

- **Path:** `clean\flood_days\`
- **Rows:** 1,149
- **One row is:** one flood event at one non-tidal FloodNet sensor.
- **Rules:** R11, R12, R13.

| Column | Type | Meaning |
|---|---|---|
| sensor_id | string | FloodNet sensor |
| borough | string | Sensor borough |
| nta | string | Neighborhood Tabulation Area code, for example BK0103 |
| street_name | string | Sensor street |
| station | string | Nearest NOAA station: USW00094728 Central Park, USW00014732 LaGuardia, USW00094789 JFK |
| flood_date | date | New York calendar date the flood started |
| max_depth_in | double | Maximum flood depth in inches |
| duration_min | double | Total duration in minutes |

## clean\stop_lookup

- **Path:** `clean\stop_lookup\`
- **Rows:** 3,874 (3,763 inside a DSNY zone)
- **One row is:** one bus timepoint stop.
- **Rules:** straight typed copy of `stop_lookup_dsny.csv`, which the Week 6 notebook built by point-in-polygon against the DSNY zones. Not recomputed here.

| Column | Type | Meaning |
|---|---|---|
| stop_id | int | Bus stop id |
| lat, lon | double | Stop position |
| x_ft, y_ft | double | Same position in NY State Plane feet (EPSG:2263) |
| dsny_district, dsny_section, schedule_code | string | DSNY zone the stop falls in, null outside every zone |
| freq_refuse, freq_recycling | string | Pickup days of that zone |

---

## clean\raw_parquet (typed copies, no rows dropped)

### raw_parquet\bus_2025_present and raw_parquet\bus_2023_2024

- **Rows:** 9,694,073 and 11,656,097
- **One row is:** same as bus_all.
- **Rules:** R1. All 24 raw columns in snake_case with the same names and types as the first 21 rows of the bus_all table above, plus `timepoint_stop_georeference` and `next_timepoint_stop_georeference` (string, WKT point in lon/lat) and `source_file`. `year` is stored in the file here.

### raw_parquet\permits

- **Rows:** 3,952,462
- **One row is:** one DOT street or sidewalk work permit.
- **Rules:** R8, R9, R14.
- **About the row count.** The raw CSV has 3,959,124 lines after the header, which is the count Spark reported in Weeks 5 to 7. But 6,486 permits have line breaks (6,662 in total) inside a quoted comment field. Read correctly there are 3,952,462 permits, and 3,952,462 + 6,662 = 3,959,124. Spark's default line-by-line read split those records and lost their later columns, including the location.

| Column | Type | Meaning |
|---|---|---|
| permit_number ... location_geometry | string | The 39 raw columns in snake_case, all kept as text: permit_number, application_tracking_id, sequence_number, application_type_short_desc, permit_status_id, permit_status_short_desc, permit_series_id, permit_series_short_desc, permit_type_id, permit_type_desc, permit_number_of_zones, permit_linear_feet, permit_total_sq_feet, permit_estimated_number_of_cuts, equipment_type_desc, number_of_containers, number_of_mini_containers, specific_stipulations, previous_permit_number, next_permit_number, emergency_issue_date, permit_issue_date, issued_work_start_date, issued_work_end_date, borough_name, permit_house_number, on_street_name, from_street_name, to_street_name, permittee_name, permit_purpose_comments, permit_location_comments, pavement_short_desc, side_walk_short_desc, created_on, modified_on, oft_code, wkt, location_geometry |
| work_start_date | date | Parsed `issued_work_start_date` (R8). Null on 18,113 rows with no start date |
| work_end_date | date | Parsed `issued_work_end_date` (R8) |
| x_ft, y_ft | double | Parsed from `wkt` when it is a point (R9). Null otherwise |
| embedded_line_breaks | int | Number of line breaks inside this record's quoted fields (R14). 0 for almost every row |

### raw_parquet\dsny_frequencies

- **Rows:** 610
- **One row is:** one DSNY collection zone (a section and frequency pair, 232 sections) with its pickup days and boundary. Current schedule only.

| Column | Type | Meaning |
|---|---|---|
| district | string | Sanitation district, for example BKN05 |
| section | string | Sanitation section, for example BKN053 |
| frequency | string | Frequency letter within the section |
| schedule_code | string | Raw `SCHEDULECODE` |
| freq_refuse, freq_recycling, freq_organics, freq_bulk | string | Pickup days for each stream, for example `Mon, Thu` |
| object_id | int | Raw `ObjectID` |
| shape_area, shape_length | double | Polygon area and perimeter as published |
| multipolygon | string | Zone boundary as WKT in lon/lat |

### raw_parquet\flood_events

- **Rows:** 3,526
- **One row is:** one flood event at one sensor (tidal and non-tidal).
- **Rules:** R11.

| Column | Type | Meaning |
|---|---|---|
| sensor_name, sensor_id | string | Sensor |
| flood_start_text, flood_end_text | string | Raw GMT date-time text |
| flood_start_gmt, flood_end_gmt | timestamp (no zone) | Parsed GMT clock time |
| flood_date_ny | date | New York calendar date of the flood start |
| max_flood_depth_in | double | Maximum depth in inches |
| time_to_max_depth_min, time_to_drain_min, total_duration_min | double | Minutes |
| duration_over_4in_min, duration_over_12in_min, duration_over_24in_min | double | Minutes above each depth |
| depth_values_in_text, depth_timestamps_sec_text | string | The full depth time series as a bracketed list, kept as text |

### raw_parquet\flood_sensors

- **Rows:** 491 (424 non-tidal, 67 tidal)
- **One row is:** one FloodNet sensor.

| Column | Type | Meaning |
|---|---|---|
| sensor_name, sensor_id | string | Sensor |
| date_installed, date_removed | date | `date_removed` is null for sensors still in place |
| tidally_influenced | string | `Yes` or `No` |
| street_name, borough | string | Location |
| zipcode, community_board, council_district, census_tract_2020, nta | string | Area codes, kept as text because they are labels |
| latitude, longitude | double | Position |
| sensor_ground_height_in | double | Sensor height above the local low point, inches |
| sensor_location | string | WKT point in lon/lat |

### raw_parquet\noaa_weather

- **Rows:** 4,155 (1,385 days at each of 3 stations, Jan 1, 2023 to Oct 16, 2026)
- **One row is:** one station-day.

| Column | Type | Meaning |
|---|---|---|
| station | string | USW00094728 Central Park, USW00014732 LaGuardia, USW00094789 JFK |
| name | string | Station name |
| date | date | Calendar day |
| awnd | double | Average wind speed, mph |
| prcp | double | Precipitation, inches |
| snow | double | Snowfall, inches |
| snwd | double | Snow depth, inches |
| tmax, tmin | int | High and low temperature, F |

---

## Taxi (added Nov 11, 2026)

Written by `build_taxi_data.py`, not by `build_clean_data.py`. Source: NYC Taxi and Limousine Commission trip record data (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Raw downloads are in `taxi_raw\` one folder up (10.5 GB) and are never edited. Counts per file and per rule are in `build_summary_taxi.json`.

- Yellow taxi: every month from Jan 2023 to Sep 2026 (45 files).
- High Volume FHV (Uber and Lyft): Jan to Aug 2024 and Jan to Aug 2025 only (16 files). The other months were left out on purpose because each file is about 0.5 GB.
- Timestamps are local New York clock time as published.

Load in Spark with the same loader:

```python
taxi_trips     = load_clean("taxi", "trips")       # 473,948,810 rows
taxi_zone_hour = load_clean("taxi", "zone_hour")   #   7,147,749 rows
taxi_zones     = load_clean("taxi", "zones")       #         265 rows
```

### Taxi cleaning rules

| # | Rule | Rows removed, yellow | Rows removed, Uber/Lyft |
|---|---|---:|---:|
| T1 | Pickup date is inside the file's month (files carry stray trips stamped with other months and years) | 1,532 | 0 |
| T2 | Duration (drop-off minus pickup) is 1 to 180 minutes | 2,888,906 | 39,877 |
| T3 | Distance is 0.1 to 50 miles | 3,349,906 | 504,922 |
| T4 | Speed (miles / hours) is 1 to 60 mph | 128,304 | 15,348 |
| | Raw rows | 161,781,947 | 319,095,658 |
| | Rows kept | 155,413,299 | 318,535,511 |

Rules are applied in order, so a row is counted under the first rule it fails. A row with a missing value fails that rule.

### clean\taxi\trips

- **Path:** `clean\taxi\trips\service=yellow|fhvhv\year=YYYY\<service>_YYYY-MM.parquet`
- **Rows:** 473,948,810 (yellow 155,413,299, Uber/Lyft 318,535,511). 7.3 GB.
- **One row is:** one trip.
- **Rules:** T1 to T4. Each raw file has its own schema, so columns are found by name and cast explicitly, one file at a time.

| Column | Type | Meaning |
|---|---|---|
| pickup_ts, dropoff_ts | timestamp (no zone) | Local New York time as published |
| pu_zone, do_zone | smallint | TLC taxi zone of pickup and drop-off. 264 and 265 mean unknown or outside the city |
| trip_miles | float | Yellow: `trip_distance` from the taximeter. Uber/Lyft: `trip_miles` |
| duration_min | float | Drop-off minus pickup in minutes |
| mph | float | `trip_miles / (duration_min / 60)` |
| cbd_fee | float | `cbd_congestion_fee`, the congestion zone charge. Null in every file before 2025 |
| service | string | `yellow` or `fhvhv` (folder name) |
| year | int | Year of the file (folder name) |

### clean\taxi\zone_hour

- **Path:** `clean\taxi\zone_hour\zone_hour.parquet`
- **Rows:** 7,147,749
- **One row is:** one service, date, hour and pickup zone. Most notebook queries use this table.
- A trip is counted where and when it started, even if it left the zone.

| Column | Type | Meaning |
|---|---|---|
| service | string | `yellow` or `fhvhv` |
| date | date | Pickup date |
| year, month | int | From the pickup date |
| day_of_week | string | Monday to Sunday |
| hour | int | Pickup hour, 0 to 23 |
| pu_zone | smallint | Pickup zone |
| trips | bigint | Number of trips |
| total_miles | double | Sum of `trip_miles` |
| total_min | double | Sum of `duration_min` |
| mph | double | `total_miles / (total_min / 60)`. The speed of the group as a whole |
| trips_cbd_fee | bigint | Trips with `cbd_fee > 0`. 0 before 2025 |

### clean\taxi\zones

- **Path:** `clean\taxi\zones\zones.parquet`
- **Rows:** 265 (263 with a shape. 264 Unknown and 265 Outside of NYC have none)
- **One row is:** one TLC taxi zone, from `taxi_zone_lookup.csv` and the `taxi_zones.zip` shapefile (EPSG:2263).

| Column | Type | Meaning |
|---|---|---|
| zone_id | smallint | TLC LocationID |
| borough | string | Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR, Unknown or N/A |
| zone_name | string | Zone name. Some names repeat (Corona is 56 and 57. Governor's Island/Ellis Island/Liberty Island is 103, 104 and 105) |
| service_zone | string | Yellow Zone, Boro Zone, Airports and so on |
| centroid_x_ft, centroid_y_ft | double | Centroid in NY State Plane feet (EPSG:2263), same system as the bus stops |
| centroid_lat, centroid_lon | double | The same point in latitude and longitude |
| area_sq_mi | double | Area in square miles |
| geometry_wkt | string | Boundary as WKT in longitude/latitude, for maps |
