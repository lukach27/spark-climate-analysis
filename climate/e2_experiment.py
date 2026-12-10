import argparse
import json
import os
import sys
from collections import Counter
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import climate_analysis as ca  # noqa: E402
from e1_experiment import run  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default=os.path.expanduser("~/gsod-data"))
    p.add_argument("--out", default=str(HERE.parent / "output" / "experiments"))
    p.add_argument("--years", nargs="+", type=int, default=[2023])
    p.add_argument("--partitions", type=int, default=48)
    p.add_argument("--pause", action="store_true")
    args = p.parse_args()

    spark = SparkSession.builder.appName("E2-shuffle-cost").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    sc.addPyFile(str(HERE / "climate_analysis.py"))
    countries = ca.read_country_list(Path(args.data, "country-list.txt"))
    countries_bc = sc.broadcast(countries)
    acc = sc.accumulator(Counter(), ca.CounterParam())

    recs = ca.load_records(sc, args, countries_bc, acc).persist(StorageLevel.MEMORY_AND_DISK)
    recs.count()
    temps = recs.filter(lambda r: r[ca.TEMP] is not None)
    results = []

    def with_group_by_key():
        return (temps.map(lambda r: ((r[ca.COUNTRY], r[ca.YEAR]), r[ca.TEMP]))
                     .groupByKey()                       # every value goes through the shuffle
                     .mapValues(lambda vs: sum(vs) / len(vs))
                     .collect())

    def with_reduce_by_key():
        return (temps.map(lambda r: ((r[ca.COUNTRY], r[ca.YEAR]), (r[ca.TEMP], 1)))
                     .reduceByKey(ca.add)                # combines inside each partition first
                     .mapValues(lambda v: v[0] / v[1])
                     .collect())

    r1, m1 = run(sc, "groupByKey", with_group_by_key)
    r2, m2 = run(sc, "reduceByKey", with_reduce_by_key)
    same = {k: round(v, 6) for k, v in r1} == {k: round(v, 6) for k, v in r2}
    m1.update(test="aggregation", variant="groupByKey", same_result=same)
    m2.update(test="aggregation", variant="reduceByKey", same_result=same)
    results += [m1, m2]

    by_code = temps.map(lambda r: (ca.country_code(r[ca.NAME]), (r[ca.TEMP], 1)))

    def with_broadcast():
        return (by_code.map(lambda kv: (countries_bc.value.get(kv[0], "UNMAPPED"), kv[1]))
                       .reduceByKey(ca.add)
                       .collect())

    def with_join():
        countries_rdd = sc.parallelize(list(countries.items()))
        return (by_code.leftOuterJoin(countries_rdd)    # shuffles both RDDs by FIPS code
                       .map(lambda kv: (kv[1][1] or "UNMAPPED", kv[1][0]))
                       .reduceByKey(ca.add)
                       .collect())

    r3, m3 = run(sc, "broadcast", with_broadcast)
    r4, m4 = run(sc, "join", with_join)
    same = ({k: (round(s, 3), n) for k, (s, n) in r3} == {k: (round(s, 3), n) for k, (s, n) in r4})
    m3.update(test="country lookup", variant="broadcast variable", same_result=same)
    m4.update(test="country lookup", variant="RDD join (leftOuterJoin)", same_result=same)
    results += [m3, m4]

    Path(args.out).mkdir(parents=True, exist_ok=True)
    table = ["| test | variant | time (s) | stages | tasks | shuffle write (MB) | shuffle read (MB) | same result |",
             "|---|---|---|---|---|---|---|---|"]
    for m in results:
        table.append(f"| {m['test']} | {m['variant']} | {m['wall_s']} | {m['stages']} | {m['tasks']} | "
                     f"{m['shuffle_write_mb']} | {m['shuffle_read_mb']} | {m['same_result']} |")
    Path(args.out, "e2_table.md").write_text("\n".join(table) + "\n", encoding="utf-8")
    with open(Path(args.out, "e2.jsonl"), "w", encoding="utf-8") as f:
        for m in results:
            f.write(json.dumps(m) + "\n")
    print("\n".join(table))
    for m in results:
        print(m["variant"], "per stage (id, tasks, executor s, shuffle write MB, shuffle read MB):", m["per_stage"])
    if args.pause:
        input(f"Spark UI {sc.uiWebUrl} - screenshot Stages tab, then Enter...")
    spark.stop()


if __name__ == "__main__":
    main()
