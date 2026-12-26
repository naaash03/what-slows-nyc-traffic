# What Slows NYC Traffic?

Everybody in New York has a theory. It's the garbage trucks, the rain, the construction, the school buses, the congestion toll. I wanted to stop guessing and let the data answer it.

This project uses PySpark to process **481 million taxi, Uber and Lyft trips** and analyze **21 million MTA bus speed records** next to weather, street flooding, construction permits, the school calendar and the garbage pickup schedule, from January 2023 to September 2026.

Final project for Distributed Big Data Analytics II, MS in Data Science, St. John's University, Fall 2026.

![Bus speeds on weekday afternoons](final_figures/map_bus_afternoon_speed.png)

## What I found

**1. The clock is the biggest factor.** On an average weekday a yellow taxi needs 2.7 minutes to go a mile at 4 am and 6.0 minutes at 3 pm. Traffic volume explains most of the gap between day and night, but not why 3 pm is 38% slower than 9 pm with about the same number of taxi trips.

![Same number of trips, slower afternoon](final_figures/finding1b_traffic_loop.png)

**2. Garbage pickup days are not the cause.** This was my first hunch, and the raw data agreed with it. Afternoon buses were 0.33 mph slower on pickup days. Once each bus segment was compared only with itself, the gap dropped to 0.008 mph.

![Raw gap against fair comparison](final_figures/finding2_raw_vs_fair_pickup.png)

**3. The congestion zone got faster in 2025.** From 2024 to 2025, Uber and Lyft trips in the zone sped up about 4%, which is 0.41 mph more than the rest of Manhattan. Buses and yellow taxis showed no clear gain against the rest of Manhattan. In 2026, where I only have buses and yellow taxis, the zone slowed down compared with the rest of Manhattan.

**4. A daily model explains about 80% of the variation in travel time.** Trip volume matters most, then weekends, holidays, rain, snow and darker evenings. A version without year effects still explained 59% of 2026, a year it had never seen. Guessing from the day of the week gets 43%.

## How it works

1. **Read:** Spark reads 61 monthly trip files (about 10.5 GB) whose columns don't match each other.
2. **Clean:** four rules remove about 1.5% of trips, such as impossible speeds and dates outside the file's month.
3. **Aggregate:** one pass groups every trip by zone, date and hour. It took 5.3 minutes on a laptop.
4. **Check:** I built the same taxi table separately in DuckDB. All 7.1 million cells matched on trip counts.
5. **Compare fairly:** each street is compared with itself at the same hour, weekday and month, with a placebo test.
6. **Model:** a Spark MLlib regression on 1,355 days, with Newey-West standard errors.

## What this can't tell you

- Taxi trips are not all traffic. There are no counts of trucks or private cars.
- 88% of the yellow taxi trips in the daily model start in Manhattan, so I also ran it by borough.
- There is no comparison city, so I can't prove the toll caused the change in 2025.

## What's in here

| Path | What it is |
|---|---|
| `what_slows_nyc_traffic.ipynb` | The full analysis with outputs |
| `what_slows_nyc_traffic_slides.pdf` | The class presentation |
| `final_figures/`, `final_tables/` | Every chart and result table |
| `data/` | Download, cleaning and validation scripts, plus the data dictionary |

## Run it yourself

The raw data is too big for GitHub, so the scripts download it. Plan for about 26 GB of free space. The download script is for Windows PowerShell, and Spark needs Java.

```
pip install -r requirements.txt
powershell -ExecutionPolicy Bypass -File data\download_project_data.ps1
python data\clean\build_clean_data.py
python data\clean\build_taxi_data.py
jupyter notebook what_slows_nyc_traffic.ipynb
```

The public datasets keep growing, so a fresh download can give slightly different numbers than mine.

## Data sources

MTA Bus Route Segment Speeds (data.ny.gov), NYC TLC Trip Record Data, NYC DOT Street Construction Permits, DSNY Frequencies and FloodNet (NYC Open Data), NOAA daily weather, and the NYC Public Schools calendar. Links are at the top of the notebook.

**Adam Nash** | [github.com/naaash03](https://github.com/naaash03)
