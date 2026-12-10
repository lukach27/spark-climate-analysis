import argparse
import json
import os
import sys
import time
import urllib.request
from collections import Counter
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import climate_analysis as ca  # noqa: E402


def stage_metrics(sc, group, wall):
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    st = sc.statusTracker()
    stages = sorted({s for j in st.getJobIdsForGroup(group) for s in st.getJobInfo(j).stageIds})
    m = {"wall_s": round(wall, 1), "jobs": len(st.getJobIdsForGroup(group)), "stages": 0, "tasks": 0,
         "shuffle_write_mb": 0.0, "shuffle_read_mb": 0.0, "per_stage": []}
    for sid in stages:
        for a in json.load(urllib.request.urlopen(f"{base}/stages/{sid}")):
            if a["status"] != "COMPLETE":
                continue
            m["stages"] += 1
            m["tasks"] += a["numCompleteTasks"]
            m["shuffle_write_mb"] += a["shuffleWriteBytes"] / 1e6
            m["shuffle_read_mb"] += a["shuffleReadBytes"] / 1e6
            m["per_stage"].append((sid, a["numCompleteTasks"], round(a["executorRunTime"] / 1000, 1),
                                   round(a["shuffleWriteBytes"] / 1e6, 2), round(a["shuffleReadBytes"] / 1e6, 2)))
    m["shuffle_write_mb"] = round(m["shuffle_write_mb"], 2)
    m["shuffle_read_mb"] = round(m["shuffle_read_mb"], 2)
    return m


def run(sc, group, fn):
    sc.setJobGroup(group, group)
    t = time.time()
    result = fn()
    wall = time.time() - t
    time.sleep(1)
    return result, stage_metrics(sc, group, wall)


def country_year_mean(recs):
    return (recs.filter(lambda r: r[ca.TEMP] is not None)
                .map(lambda r: ((r[ca.COUNTRY], r[ca.YEAR]), (r[ca.TEMP], 1)))
                .reduceByKey(ca.add)                  # only shuffle -> 2 stages
                .mapValues(lambda v: v[0] / v[1]))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("exp", choices=["e1", "cache"])
    p.add_argument("--data", default=os.path.expanduser("~/gsod-data"))
    p.add_argument("--out", default=str(HERE.parent / "output" / "experiments"))
    p.add_argument("--years", nargs="+", type=int, default=[2023])
    p.add_argument("--partitions", type=int, default=48, help="0 = no coalesce (one task per file)")
    p.add_argument("--pause", action="store_true")
    args = p.parse_args()

    spark = SparkSession.builder.appName(f"{args.exp}-{'-'.join(map(str, args.years))}").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    sc.addPyFile(str(HERE / "climate_analysis.py"))
    countries_bc = sc.broadcast(ca.read_country_list(Path(args.data, "country-list.txt")))
    acc = sc.accumulator(Counter(), ca.CounterParam())
    Path(args.out).mkdir(parents=True, exist_ok=True)

    if args.exp == "e1":
        recs = ca.load_records(sc, args, countries_bc, acc)
        res, m = run(sc, "e1", lambda: country_year_mean(recs).collect())
        m.update(master=sc.master, cores=sc.defaultParallelism, years=args.years,
                 partitions=args.partitions, result_rows=len(res))
        rows = [m]
    else:
        def two_queries(recs):
            a = country_year_mean(recs).count()
            b = recs.filter(lambda r: r[ca.TMAX] is not None).map(lambda r: r[ca.TMAX]).max()
            return a, b
        plain = ca.load_records(sc, args, countries_bc, acc)
        _, m1 = run(sc, "no-cache", lambda: two_queries(plain))
        m1.update(variant="no cache: each action re-reads and re-parses all CSV files")
        cached = ca.load_records(sc, args, countries_bc, acc).persist(StorageLevel.MEMORY_AND_DISK)
        _, m2 = run(sc, "cache-fill", lambda: cached.count())
        m2.update(variant="MEMORY_AND_DISK: first action (count) reads, parses and stores the RDD")
        _, m3 = run(sc, "cached", lambda: two_queries(cached))
        m3.update(variant="MEMORY_AND_DISK: same two queries served from the cache")
        storage = json.load(urllib.request.urlopen(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/storage/rdd"))
        m3["storage"] = [{k: s[k] for k in ("name", "numCachedPartitions", "memoryUsed", "diskUsed")} for s in storage]
        rows = [m1, m2, m3]

    with open(Path(args.out, f"{args.exp}.jsonl"), "a", encoding="utf-8") as f:
        for m in rows:
            f.write(json.dumps(m) + "\n")
            print("RESULT", json.dumps(m), flush=True)
    if args.pause:
        input(f"Spark UI {sc.uiWebUrl} - screenshots (Jobs, Stages, DAG, Storage), then Enter...")
    spark.stop()


if __name__ == "__main__":
    main()
