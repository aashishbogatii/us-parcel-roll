"""Alameda assessor ArcGIS layer -> raw.parquet."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
import requests

PAGES_PER_PART = 100
TYPES = {
    "esriFieldTypeOID": pa.int64(), "esriFieldTypeInteger": pa.int64(), "esriFieldTypeSmallInteger": pa.int64(),
    "esriFieldTypeDouble": pa.float64(), "esriFieldTypeSingle": pa.float64(), "esriFieldTypeString": pa.string(),
    "esriFieldTypeDate": pa.int64(),
}


def run(county, limit=None):
    url = county.get("roll_url")
    meta = requests.get(url, params={"f": "json"}, timeout=60).json()
    fields = [f for f in meta["fields"] if f["type"] in TYPES and "(" not in f["name"]]   # no geometry
    schema = pa.schema([(f["name"], TYPES[f["type"]]) for f in fields])
    page = meta["maxRecordCount"]
    stats = requests.get(f"{url}/query", timeout=120, params={"where": "1=1", "f": "json", "outStatistics": json.dumps([
        {"statisticType": "min", "onStatisticField": "OBJECTID", "outStatisticFieldName": "lo"},
        {"statisticType": "max", "onStatisticField": "OBJECTID", "outStatisticFieldName": "hi"}])}).json()
    lo, hi = stats["features"][0]["attributes"]["lo"], stats["features"][0]["attributes"]["hi"]

    pages = [(a, min(a + page - 1, hi)) for a in range(lo, hi + 1, page)]
    parts = [pages[i:i + PAGES_PER_PART] for i in range(0, len(pages), PAGES_PER_PART)]
    part_file = lambda part: county.raw_dir / f"_part_{part[0][0]}.parquet"
    todo = [p for p in parts if not part_file(p).exists()]
    if limit:
        todo = todo[:1]
    print(f"  {len(pages):,} pages of {page}, {sum(map(len, todo)):,} to fetch")

    def fetch(a_b):
        a, b = a_b
        params = {"where": f"OBJECTID BETWEEN {a} AND {b}", "outFields": ",".join(schema.names),
                  "returnGeometry": "false", "f": "json"}
        for attempt in range(5):
            try:
                r = requests.get(f"{url}/query", params=params, timeout=180)
                if r.status_code in (429, 503):    # rate limited
                    try:
                        seconds = float(r.headers.get("Retry-After"))
                    except (TypeError, ValueError):
                        seconds = 5.0
                    print(f"  {r.status_code}: waiting {seconds * 2 ** attempt:.0f}s")
                    time.sleep(seconds * 2 ** attempt)
                    continue
                return [f["attributes"] for f in r.json()["features"]]
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(2 ** attempt)
        raise RuntimeError(f"pages {a}-{b}: still rate limited after 5 tries; run again later")

    with ThreadPoolExecutor(county.get("scrape.concurrency", 4)) as pool:
        for k, part in enumerate(todo, 1):
            rows = [r for page_rows in pool.map(fetch, part) for r in page_rows]
            pq.write_table(pa.Table.from_pylist(rows, schema), part_file(part))
            print(f"  part {k}/{len(todo)}: {len(rows):,} rows", flush=True)

    if all(part_file(p).exists() for p in parts):
        out = county.raw_dir / "raw.parquet"
        with pq.ParquetWriter(out, schema, compression="zstd") as w:
            for p in parts:
                w.write_table(pq.read_table(part_file(p)))
                part_file(p).unlink()
        print(f"  -> {out}")
