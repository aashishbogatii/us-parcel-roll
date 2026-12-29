"""San Bernardino: Assessor roll + characteristics files, county address points and parcel layer -> raw/."""

import io
import json
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
import requests

HEADERS = {"User-Agent": "Mozilla/5.0"}


def run(county, limit=None):
    page = requests.get(county.get("files_page"), headers=HEADERS, timeout=60).text
    for name, pattern in county.get("files").items():
        url = re.search(rf'href="(https?://[^"]*?{pattern})"', page).group(1)
        data = requests.get(url, headers=HEADERS, timeout=600).content
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            (county.raw_dir / f"{name}.txt").write_bytes(z.read(z.namelist()[0]))
        print(f"  {name}: {url.rsplit('/', 1)[1]} ({len(data) / 1e6:.0f} MB)")
    layer(county.get("address_points"), "PRCLNUM,FULLADDR,UNITID,MUNICIPALITY,ROV_ZIPC,STATUS",
          county.raw_dir / "address_points.parquet", county.get("scrape.concurrency", 4), geometry=True)
    layer(county.get("parcel_layer"), "APN,NEIGHBOR,Latitude,Longitude",
          county.raw_dir / "parcel_layer.parquet", county.get("scrape.concurrency", 4))


def get(url, **params):
    for attempt in range(5):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=180)
            if r.status_code not in (429, 503) and "error" not in (j := r.json()):    # ArcGIS errors come as 200 + {"error"}
                return j
        except Exception:
            if attempt == 4:
                raise
        time.sleep(5 * 2 ** attempt)
    raise RuntimeError(f"{url}: still rate limited; run again later")


def layer(url, fields, out, threads, geometry=False):
    """Whole ArcGIS layer by object-id ranges -> parquet (all text; lon / lat for points)."""
    meta = get(url, f="json")
    oid, page = meta.get("objectIdField", "OBJECTID"), meta["maxRecordCount"]
    stats = get(f"{url}/query", where="1=1", f="json", outStatistics=json.dumps([
        {"statisticType": "min", "onStatisticField": oid, "outStatisticFieldName": "lo"},
        {"statisticType": "max", "onStatisticField": oid, "outStatisticFieldName": "hi"}]))["features"][0]["attributes"]
    stats = {k.lower(): int(v) for k, v in stats.items()}    # some servers upper-case the names or send floats
    ranges = [(a, a + page - 1) for a in range(stats["lo"], stats["hi"] + 1, page)]

    def fetch(r):
        features = get(f"{url}/query", where=f"{oid} BETWEEN {r[0]} AND {r[1]}", outFields=fields, f="json",
                       returnGeometry=str(geometry).lower(), outSR=4326)["features"]
        rows = []
        for f in features:
            row = {k: None if v is None else str(v) for k, v in f["attributes"].items()}
            if geometry:
                g = f.get("geometry") or {}
                row |= {"lon": g.get("x"), "lat": g.get("y")}
            rows.append(row)
        return rows

    with ThreadPoolExecutor(threads) as pool:
        rows = [row for part in pool.map(fetch, ranges) for row in part]
    pq.write_table(pa.Table.from_pylist(rows), out, compression="zstd")
    print(f"  {len(rows):,} rows -> {out}")
