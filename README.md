# Global Climate Analysis with Spark (NOAA GSOD)

A PySpark application (RDD API) that cleans about 12 million daily weather records from the NOAA Global Surface Summary of the Day (2022–2024), converts them to metric units, attaches country names, and computes temperature statistics per station and per country.

## What it does

- Cleans the raw CSVs: headers, malformed lines and per-field missing codes, counted per reason with an accumulator.
- Adds year, month, season (swapped for the southern hemisphere) and the country, through a broadcast lookup of FIPS codes.
- Computes monthly and yearly mean temperatures per station and per country, aggregating (sum, count) pairs with `reduceByKey`.
- Computes the trend (°C/year, least-squares slope) per station and per country, the top 10 warming and cooling countries, and the warmest year on a consistent set of stations.
- Finds the top 10 stations by daily maximum temperature, with a filter against broken sensors.
- Saves every result as a CSV in `output/`, plus `summary.txt` and `validation.txt`.

Some results: 2024 was the warmest year (13.81 °C on 7,673 consistent stations), and the highest valid daily maximum was 53.0 °C in Abadan, Iran.

## Distributed execution study

- **E1, scalability:** `local[1]` to `local[*]` (12 threads on 6 cores) gives about a 2× speed-up, limited by the physical cores, one disk and the serial parts. Merging the ~37,000 small files into 48 partitions with `coalesce` makes it about 10× faster than one partition per file.
- **Cache:** persisting the cleaned RDD with `MEMORY_AND_DISK` cut the same queries from 108 s to 11 s.
- **E2, shuffle cost:** `reduceByKey` shuffles 74× less data than `groupByKey`, and a broadcast lookup is about 2× faster than an RDD join.

The tables are in `output/experiments/`.

## Run it

Needs Java 17, Python 3 and PySpark 4.1 (I used WSL2 Ubuntu).

```bash
python climate/download_data.py 2022 2023 2024    # downloads GSOD to data/ (~2.7 GB)
bash climate/setup_wsl.sh                        # creates ~/spark-venv and copies the data to ~/gsod-data
source ~/spark-venv/bin/activate
cd climate
spark-submit --master "local[*]" --driver-memory 12g climate_analysis.py --years 2022 2023 2024
```

Options: `--data`, `--out`, `--years`, `--partitions`, `--min-days-month`, `--min-days-year`, `--min-stations`, `--max-spike`, `--top`, `--pause` (keeps the Spark UI open).

Experiments: `bash climate/run_e1.sh` for E1 and the cache comparison, and `spark-submit e2_experiment.py --years 2023` for E2.

`output/temp_monthly.csv` (23 MB) is not in the repository; the program regenerates it.

## Files

| Path | Contents |
|---|---|
| `climate/climate_analysis.py` | the main program |
| `climate/e1_experiment.py`, `climate/run_e1.sh` | E1 and the cache comparison |
| `climate/e2_experiment.py` | E2: groupByKey vs reduceByKey, broadcast vs join |
| `climate/download_data.py`, `climate/setup_wsl.sh` | data download and environment setup |
| `output/` | results and experiment tables |

Data: [NOAA GSOD](https://www.ncei.noaa.gov/data/global-summary-of-the-day/).

Luka Čuturilo
