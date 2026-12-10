import argparse
import os
import re
import sys
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

GSOD_BUCKET = "https://noaa-gsod-pds.s3.amazonaws.com"
COUNTRY_LIST_URLS = [
    "https://www.ncei.noaa.gov/pub/data/noaa/country-list.txt",
    "https://noaa-isd-pds.s3.amazonaws.com/country-list.txt",
]


def list_keys(year):
    keys, token = [], None
    while True:
        url = f"{GSOD_BUCKET}/?list-type=2&prefix={year}/"
        if token:
            url += "&continuation-token=" + urllib.parse.quote(token)
        xml = urllib.request.urlopen(url, timeout=60).read().decode()
        keys += [(k, int(s)) for k, s in re.findall(r"<Key>([^<]+\.csv)</Key>.*?<Size>(\d+)</Size>", xml)]
        m = re.search(r"<NextContinuationToken>([^<]+)<", xml)
        if not m:
            return keys
        token = m.group(1)


def fetch(url, dest, size=None, retries=4):
    if os.path.exists(dest) and (size is None or os.path.getsize(dest) == size):
        return "skip"
    for attempt in range(retries):
        try:
            data = urllib.request.urlopen(url, timeout=60).read()
            tmp = dest + ".part"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, dest)
            return "ok"
        except Exception as e:  # noqa: BLE001
            err = e
    return f"FAIL {err}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("years", nargs="+")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data"))
    ap.add_argument("--threads", type=int, default=32)
    a = ap.parse_args()
    out = os.path.abspath(a.out)
    os.makedirs(out, exist_ok=True)

    cl = os.path.join(out, "country-list.txt")
    for u in COUNTRY_LIST_URLS:
        if fetch(u, cl) in ("ok", "skip"):
            print("country-list.txt OK from", u)
            break

    for y in a.years:
        keys = list_keys(y)
        ydir = os.path.join(out, "gsod", y)
        os.makedirs(ydir, exist_ok=True)
        total = sum(s for _, s in keys)
        print(f"{y}: {len(keys)} files, {total / 1e6:.0f} MB -> {ydir}", flush=True)
        jobs = [(f"{GSOD_BUCKET}/{k}", os.path.join(ydir, k.split("/")[-1]), s) for k, s in keys]
        with ThreadPoolExecutor(a.threads) as ex:
            res = list(ex.map(lambda j: fetch(*j), jobs))
        fails = [j[0] for j, r in zip(jobs, res) if r.startswith("FAIL")]
        print(f"{y}: ok={res.count('ok')} skip={res.count('skip')} fail={len(fails)}", flush=True)
        for f in fails[:20]:
            print("  FAIL", f)
    return 0


if __name__ == "__main__":
    sys.exit(main())
