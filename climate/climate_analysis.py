import argparse
import csv
import io
import os
import shutil
import sys
import time
from collections import Counter
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark import AccumulatorParam, StorageLevel
from pyspark.sql import SparkSession

HEADER = ["STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION", "NAME",
          "TEMP", "TEMP_ATTRIBUTES", "DEWP", "DEWP_ATTRIBUTES", "SLP", "SLP_ATTRIBUTES",
          "STP", "STP_ATTRIBUTES", "VISIB", "VISIB_ATTRIBUTES", "WDSP", "WDSP_ATTRIBUTES",
          "MXSPD", "GUST", "MAX", "MAX_ATTRIBUTES", "MIN", "MIN_ATTRIBUTES",
          "PRCP", "PRCP_ATTRIBUTES", "SNDP", "FRSHTT"]
COL = {name: i for i, name in enumerate(HEADER)}

MISSING = {"TEMP": 9999.9, "MAX": 9999.9, "MIN": 9999.9, "PRCP": 99.99, "WDSP": 999.9, "GUST": 999.9}
TEMP_RANGE = (-90.0, 60.0)

(ST, NAME, COUNTRY, DATE, YEAR, MONTH, LAT, SEASON,
 TEMP, TMAX, TMIN, PRCP, WDSP, GUST, FLAGS) = range(15)

SEASONS_NORTH = {12: "winter", 1: "winter", 2: "winter", 3: "spring", 4: "spring", 5: "spring",
                 6: "summer", 7: "summer", 8: "summer", 9: "autumn", 10: "autumn", 11: "autumn"}
OPPOSITE = {"winter": "summer", "summer": "winter", "spring": "autumn", "autumn": "spring"}


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default=os.path.expanduser("~/gsod-data"),
                   help="folder with gsod/<year>/*.csv and country-list.txt")
    p.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "output"))
    p.add_argument("--years", nargs="+", type=int, default=[2022, 2023, 2024])
    p.add_argument("--partitions", type=int, default=48,
                   help="coalesce the small input files into N partitions (0 = one per file)")
    p.add_argument("--min-days-month", type=int, default=20, help="a month is valid with >= N days with TEMP")
    p.add_argument("--min-days-year", type=int, default=300, help="a year is complete with 12 months and >= N days")
    p.add_argument("--min-stations", type=int, default=3, help="a country is ranked with >= N stations")
    p.add_argument("--max-spike", type=float, default=20.0,
                   help="a daily MAX more than N C above the station's monthly mean is a sensor error")
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--pause", action="store_true", help="wait for Enter at the end so the Spark UI stays open")
    return p.parse_args()


class CounterParam(AccumulatorParam):
    def zero(self, value):
        return Counter()

    def addInPlace(self, a, b):
        a.update(b)
        return a


def read_number(row, field, bad):
    text = row[COL[field]].strip()
    try:
        value = float(text)
    except ValueError:
        bad["missing_" + field.lower()] += 1
        return None
    if abs(value - MISSING[field]) < 1e-6:
        bad["missing_" + field.lower()] += 1
        return None
    return value


def fahrenheit_to_celsius(f, field, bad):
    if f is None:
        return None
    c = (f - 32.0) * 5.0 / 9.0
    if not TEMP_RANGE[0] <= c <= TEMP_RANGE[1]:
        bad["implausible_" + field.lower()] += 1
        return None
    return c


def country_code(name):
    last = name.split()[-1] if name.split() else ""
    return last if len(last) == 2 and last.isalpha() else None


def season(month, lat):
    if lat is None:
        return None
    s = SEASONS_NORTH[month]
    return OPPOSITE[s] if lat < 0 else s


def parse_row(row, countries, years, bad):
    if not row:
        bad["removed_empty_line"] += 1
        return None
    if row[0] == "STATION":
        bad["removed_header"] += 1
        return None
    if len(row) != len(HEADER):
        bad["removed_malformed"] += 1
        return None
    station, date = row[COL["STATION"]], row[COL["DATE"]]
    try:
        year, month = int(date[0:4]), int(date[5:7])
    except ValueError:
        bad["removed_bad_date"] += 1
        return None
    if year not in years:
        bad["removed_other_year"] += 1
        return None

    name = row[COL["NAME"]].strip()
    code = country_code(name)
    country = countries.get(code)
    if country is None:
        bad["unmapped_country"] += 1
        country = f"UNMAPPED({code})"
    try:
        lat = float(row[COL["LATITUDE"]])
    except ValueError:
        lat = None
        bad["missing_latitude"] += 1
    frshtt = row[COL["FRSHTT"]].strip()
    flags = tuple(int(ch) for ch in frshtt) if len(frshtt) == 6 and set(frshtt) <= {"0", "1"} else None

    temp = fahrenheit_to_celsius(read_number(row, "TEMP", bad), "TEMP", bad)
    tmax = fahrenheit_to_celsius(read_number(row, "MAX", bad), "MAX", bad)
    tmin = fahrenheit_to_celsius(read_number(row, "MIN", bad), "MIN", bad)
    if tmax is not None and tmin is not None and tmin > tmax:
        bad["invalid_min_greater_than_max"] += 1
        tmax = tmin = None
    prcp = read_number(row, "PRCP", bad)
    if prcp is not None and row[COL["PRCP_ATTRIBUTES"]].strip() == "I":
        prcp = None
    wdsp = read_number(row, "WDSP", bad)
    gust = read_number(row, "GUST", bad)

    bad["records_ok"] += 1
    return (station, name, country, date, year, month, lat, season(month, lat),
            temp, tmax, tmin,
            None if prcp is None else prcp * 25.4,
            None if wdsp is None else wdsp * 1.852,
            None if gust is None else gust * 1.852,
            flags)


def load_records(sc, args, countries_bc, bad_acc):
    paths = ",".join(str(Path(args.data, "gsod", str(y))) for y in args.years)
    years = set(args.years) 

    def parse_partition(lines):
        countries = countries_bc.value
        bad = Counter()
        for row in csv.reader(lines):
            rec = parse_row(row, countries, years, bad)
            if rec is not None:
                yield rec
        bad_acc.add(bad)

    lines = sc.textFile(paths)
    if args.partitions > 0:
        lines = lines.coalesce(args.partitions)  # no shuffle
    return lines.mapPartitions(parse_partition)


def read_country_list(path):
    countries = {}
    with open(path, encoding="latin-1") as f:
        for line in f:
            code, name = line[:2].strip(), line[2:].strip()
            if len(code) == 2 and name and line[:4] != "FIPS":
                countries[code] = name
    return countries


def add(a, b):
    return tuple(x + y for x, y in zip(a, b))


def slope(points):
    n = len(points)
    if n < 2:
        return None
    mx = sum(x for x, _ in points) / n
    my = sum(y for _, y in points) / n
    return sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x, _ in points)


def rnd(x, digits):
    return None if x is None else round(x, digits)


def save_csv(sc, out_dir, name, header, rdd):
    def to_line(row):
        buf = io.StringIO()
        csv.writer(buf, lineterminator="").writerow(["" if v is None else v for v in row])
        return buf.getvalue()
    folder = Path(out_dir, name)
    shutil.rmtree(folder, ignore_errors=True)
    lines = sc.parallelize([",".join(header)], 1).union(rdd.map(to_line))
    lines.coalesce(1).saveAsTextFile(str(folder))
    shutil.copy(folder / "part-00000", Path(out_dir, name + ".csv"))
    shutil.rmtree(folder)


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def main():
    args = parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    spark = SparkSession.builder.appName("ClimateAnalysis-GSOD").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    log(f"Spark {spark.version}, master={sc.master}, UI={sc.uiWebUrl}")
    t_start = time.time()

    countries = read_country_list(Path(args.data, "country-list.txt"))
    countries_bc = sc.broadcast(countries)               # one copy per executor
    bad_acc = sc.accumulator(Counter(), CounterParam())

    recs = load_records(sc, args, countries_bc, bad_acc)
    recs.persist(StorageLevel.MEMORY_AND_DISK)           # reused by every analysis
    n_recs = recs.count()                                # first action, fills the cache
    cleaning = Counter(bad_acc.value)
    log(f"{n_recs:,} clean records, {recs.getNumPartitions()} partitions")
    log("take(5): " + repr(recs.take(5)))

    stations = recs.map(lambda r: (r[ST], (r[NAME], r[COUNTRY]))).reduceByKey(lambda a, b: a).collectAsMap()
    stations_bc = sc.broadcast(stations)
    MIN_M, MIN_Y, MIN_ST, N_YEARS = args.min_days_month, args.min_days_year, args.min_stations, len(args.years)

    station_month = (recs.filter(lambda r: r[TEMP] is not None)
                         .map(lambda r: ((r[ST], r[YEAR], r[MONTH]), (r[TEMP], 1)))
                         .reduceByKey(add)                                  # shuffle
                         .filter(lambda kv: kv[1][1] >= MIN_M)
                         .persist(StorageLevel.MEMORY_AND_DISK))

    save_csv(sc, out, "temp_monthly",
             ["country_name", "station_id", "station_name", "year", "month", "avg_temp_c", "n_days"],
             station_month.map(lambda kv: (stations_bc.value[kv[0][0]][1], kv[0][0], stations_bc.value[kv[0][0]][0],
                                           kv[0][1], kv[0][2], round(kv[1][0] / kv[1][1], 2), kv[1][1]))
                          .sortBy(lambda t: (t[0], t[1], t[3], t[4])))

    country_month = (station_month
                     .map(lambda kv: ((stations_bc.value[kv[0][0]][1], kv[0][1], kv[0][2]), kv[1] + (1,)))
                     .reduceByKey(add))
    save_csv(sc, out, "temp_monthly_country",
             ["country_name", "year", "month", "avg_temp_c", "n_days", "n_stations"],
             country_month.map(lambda kv: kv[0] + (round(kv[1][0] / kv[1][1], 2), kv[1][1], kv[1][2]))
                          .sortBy(lambda t: t[:3]))

    station_year = (station_month
                    .map(lambda kv: ((kv[0][0], kv[0][1]), kv[1] + (1,)))
                    .reduceByKey(add)
                    .filter(lambda kv: kv[1][2] == 12 and kv[1][1] >= MIN_Y)   # complete year
                    .persist(StorageLevel.MEMORY_AND_DISK))
    save_csv(sc, out, "temp_yearly_station",
             ["country_name", "station_id", "station_name", "year", "avg_temp_c", "n_days"],
             station_year.map(lambda kv: (stations_bc.value[kv[0][0]][1], kv[0][0], stations_bc.value[kv[0][0]][0],
                                          kv[0][1], round(kv[1][0] / kv[1][1], 2), kv[1][1]))
                         .sortBy(lambda t: (t[0], t[1], t[3])))

    consistent = set(station_year.map(lambda kv: (kv[0][0], 1)).reduceByKey(lambda a, b: a + b)
                                 .filter(lambda kv: kv[1] == N_YEARS).keys().collect())
    consistent_bc = sc.broadcast(consistent)
    station_year_c = station_year.filter(lambda kv: kv[0][0] in consistent_bc.value)
    log(f"complete station-years: {station_year.count():,}; consistent stations: {len(consistent):,}")

    country_year = (station_year_c
                    .map(lambda kv: ((stations_bc.value[kv[0][0]][1], kv[0][1]), kv[1][:2] + (1,)))
                    .reduceByKey(add)
                    .persist(StorageLevel.MEMORY_AND_DISK))
    save_csv(sc, out, "temp_yearly_country",
             ["country_name", "year", "avg_temp_c", "n_days", "n_stations"],
             country_year.map(lambda kv: kv[0] + (round(kv[1][0] / kv[1][1], 2), kv[1][1], kv[1][2]))
                         .sortBy(lambda t: t[:2]))

    station_trend = (station_year_c
                     .map(lambda kv: (kv[0][0], [(kv[0][1], kv[1][0] / kv[1][1])]))
                     .reduceByKey(lambda a, b: a + b)                       # list of (year, mean)
                     .map(lambda kv: (stations_bc.value[kv[0]][1], kv[0], stations_bc.value[kv[0]][0],
                                      len(kv[1]), rnd(slope(kv[1]), 3))))
    save_csv(sc, out, "temp_yearly_trend_station",
             ["country_name", "station_id", "station_name", "n_years", "trend_c_per_year"],
             station_trend.sortBy(lambda t: (t[0], t[1])))

    country_trend = (country_year
                     .map(lambda kv: (kv[0][0], ([(kv[0][1], kv[1][0] / kv[1][1])], kv[1][2])))
                     .reduceByKey(lambda a, b: (a[0] + b[0], min(a[1], b[1])))
                     .map(lambda kv: (kv[0], len(kv[1][0]), kv[1][1], rnd(slope(kv[1][0]), 3)))
                     .persist(StorageLevel.MEMORY_AND_DISK))
    save_csv(sc, out, "temp_yearly_trend",
             ["country_name", "n_years", "n_stations", "trend_c_per_year"],
             country_trend.sortBy(lambda t: t[0]))

    rankable = country_trend.filter(lambda t: t[1] == N_YEARS and t[2] >= MIN_ST and t[3] is not None
                                    and not t[0].startswith("UNMAPPED"))
    warming = rankable.takeOrdered(args.top, key=lambda t: -t[3])
    cooling = rankable.takeOrdered(args.top, key=lambda t: t[3])
    header = ["rank", "country_name", "trend_c_per_year", "n_stations", "n_years"]
    save_csv(sc, out, "top10_warming_countries", header,
             sc.parallelize([(i + 1, t[0], t[3], t[2], t[1]) for i, t in enumerate(warming)], 1))
    save_csv(sc, out, "top10_cooling_countries", header,
             sc.parallelize([(i + 1, t[0], t[3], t[2], t[1]) for i, t in enumerate(cooling)], 1))

    by_year = (station_year_c.map(lambda kv: (kv[0][1], kv[1][:2] + (1,))).reduceByKey(add)
                             .map(lambda kv: (kv[0], round(kv[1][0] / kv[1][1], 3), kv[1][1], kv[1][2]))
                             .sortBy(lambda t: t[0]))
    save_csv(sc, out, "warmest_year", ["year", "avg_temp_c", "n_days", "n_stations"], by_year)
    years_table = by_year.collect()
    warmest = max(years_table, key=lambda t: t[1])

    SPIKE = args.max_spike
    candidates = (recs.filter(lambda r: r[TMAX] is not None and r[TMAX] >= 35.0)
                      .map(lambda r: ((r[ST], r[YEAR], r[MONTH]), (r[TMAX], r[DATE]))))
    month_mean = station_month.mapValues(lambda v: v[0] / v[1])
    checked = candidates.join(month_mean)                    # ((st, y, m), ((tmax, date), month_mean))
    station_max = (checked.filter(lambda kv: kv[1][0][0] - kv[1][1] <= SPIKE)
                          .map(lambda kv: (kv[0][0], (kv[1][0][0], kv[1][0][1], kv[1][1])))
                          .reduceByKey(max))
    top_max = station_max.takeOrdered(args.top, key=lambda kv: -kv[1][0])
    top_rows = [(i + 1, st, stations[st][0], stations[st][1], d, round(t, 1), round(m, 1))
                for i, (st, (t, d, m)) in enumerate(top_max)]
    save_csv(sc, out, "top_max_temp_stations",
             ["rank", "station_id", "station_name", "country_name", "date", "temp_max_c", "station_month_avg_c"],
             sc.parallelize(top_rows, 1))
    raw_top = (candidates.map(lambda kv: (kv[0][0], kv[1])).reduceByKey(max)
                         .takeOrdered(args.top, key=lambda kv: -kv[1][0]))
    log("3.A done")

    val = ["== 1. Cleaning: removed / invalid per reason (accumulators, read after the first action) =="]
    val += [f"  {k:30s} {v:>12,}" for k, v in sorted(cleaning.items())]
    val.append("  (Accumulators updated inside transformations can over-count if a task is retried or a "
               "partition recomputed; here they were read right after the first count() of the persisted RDD.)")

    val.append("\n== Plausible ranges after conversion ==")
    for label, i in [("temp_c", TEMP), ("temp_max_c", TMAX), ("temp_min_c", TMIN),
                     ("precip_mm", PRCP), ("wind_kmh", WDSP), ("gust_kmh", GUST)]:
        vals = recs.map(lambda r, i=i: r[i]).filter(lambda v: v is not None)
        val.append(f"  {label:11s} min={vals.min():8.1f}  max={vals.max():8.1f}")
    order_bad = recs.filter(lambda r: None not in (r[TEMP], r[TMAX], r[TMIN])
                            and not r[TMIN] <= r[TEMP] <= r[TMAX]).count()
    val.append(f"  days with NOT temp_min <= temp_avg <= temp_max: {order_bad:,} of {n_recs:,} "
               f"({100 * order_bad / n_recs:.2f}%)")
    val.append(f"\n== Ranking sanity: top {args.top} daily max BEFORE the spike filter (max > month mean + {SPIKE} C "
               f"rejected) ==")
    for st, (t, d) in raw_top:
        kept = any(s == st and abs(r[0] - t) < 1e-9 for s, r in top_max)
        val.append(f"  {t:5.1f} C {d} {stations[st][0]} ({stations[st][1]}) -> {'kept' if kept else 'rejected/not top'}")

    val.append("\n== Coverage per year ==")
    cov = (recs.map(lambda r: ((r[ST], r[YEAR]), (1, r[DATE], r[DATE])))
               .reduceByKey(lambda a, b: (a[0] + b[0], min(a[1], b[1]), max(a[2], b[2])))
               .map(lambda kv: (kv[0][1], (1, int(kv[1][0] >= MIN_Y), kv[1][1], kv[1][2])))
               .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], min(a[2], b[2]), max(a[3], b[3])))
               .sortByKey().collect())
    for y, (n_st, n_full, first, last) in cov:
        val.append(f"  {y}: stations={n_st:,}, with >= {MIN_Y} records={n_full:,}, first={first}, last={last}")
    val.append(f"  Thresholds: month >= {MIN_M} days; year = 12 valid months and >= {MIN_Y} days; "
               f"country ranked with >= {MIN_ST} consistent stations. Consistent stations: {len(consistent):,}")

    au = sorted(country_month.filter(lambda kv: kv[0][0] == "AUSTRALIA")
                             .map(lambda kv: (kv[0][2], kv[1][:2])).reduceByKey(add)
                             .mapValues(lambda v: round(v[0] / v[1], 1)).collect())
    val.append("\n== Hemisphere: Australia mean temperature by calendar month ==\n  " +
               ", ".join(f"{m}: {t}" for m, t in au))
    au_s = sorted(recs.filter(lambda r: r[COUNTRY] == "AUSTRALIA" and r[TEMP] is not None and r[SEASON])
                      .map(lambda r: (r[SEASON], (r[TEMP], 1))).reduceByKey(add)
                      .mapValues(lambda v: round(v[0] / v[1], 1)).collect())
    val.append(f"  by local (swapped) season: {au_s}  -> 'summer' (Dec-Feb) must be the warmest")

    val.append("\n== Known stations vs public 1991-2020 normals ==")
    for pattern, normal in [("LISBOA, PO", "~17 C (IPMA normals; this station is Lisbon airport, Gago Coutinho)"),
                            ("OSLO BLINDERN", "~7 C (MET Norway, station 18700)")]:
        for st, (nm, _) in stations.items():
            if pattern in nm:
                rows = sorted(station_year.filter(lambda kv, st=st: kv[0][0] == st)
                                          .map(lambda kv: (kv[0][1], round(kv[1][0] / kv[1][1], 2))).collect())
                val.append(f"  {st} {nm}: {rows}   normal {normal}")

    unmapped = (recs.filter(lambda r: r[COUNTRY].startswith("UNMAPPED"))
                    .map(lambda r: (r[COUNTRY], (1, r[NAME]))).reduceByKey(lambda a, b: (a[0] + b[0], a[1]))
                    .collect())
    val.append(f"\n== Country mapping ==\n  unmapped codes: {len(unmapped)}")
    val += [f"    {c}: {n:,} records, e.g. '{nm}'" for c, (n, nm) in sorted(unmapped, key=lambda t: -t[1][0])]
    val.append("  Spot-check 5 stations (check by hand in country-list.txt):")
    for st in sorted(stations)[:: max(1, len(stations) // 5)][:5]:
        val.append(f"    {st} '{stations[st][0]}' -> {stations[st][1]}")

    summary = [
        f"NOAA GSOD climate analysis - years {args.years}, Spark {spark.version}, master {sc.master}",
        f"clean records {n_recs:,}; stations {len(stations):,}; consistent stations {len(consistent):,}",
        f"Warmest year (consistent set of stations): {warmest[0]} ({warmest[1]} C)   all years: {years_table}",
        f"Top {args.top} warming countries: {[(t[0], t[3]) for t in warming]}",
        f"Top {args.top} cooling countries: {[(t[0], t[3]) for t in cooling]}",
        f"Top {args.top} stations by daily max: {[(r[2], r[3], r[4], r[5]) for r in top_rows]}",
        "Note: a slope through 3 yearly means indicates a tendency, not a climate trend.",
    ]
    Path(out, "summary.txt").write_text("\n".join(summary) + "\n", encoding="utf-8")
    Path(out, "validation.txt").write_text("\n".join(val) + "\n", encoding="utf-8")
    print("\n".join(summary + [""] + val))
    log(f"TOTAL {time.time() - t_start:.1f} s")
    if args.pause:
        input(f"Spark UI: {sc.uiWebUrl} - take screenshots, then press Enter...")
    spark.stop()


if __name__ == "__main__":
    main()
