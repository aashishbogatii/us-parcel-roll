"""Contra Costa CCMAP Assessment Parcels layer -> raw.parquet; tax portal lookup for the roll-year check."""

import time
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from parcelroll.scrape import UA

TYPES = {"esriFieldTypeOID": pa.int64(), "esriFieldTypeInteger": pa.int64(), "esriFieldTypeSmallInteger": pa.int64(),
         "esriFieldTypeDouble": pa.float64(), "esriFieldTypeString": pa.string()}


def get(s, url, **params):
    for attempt in range(5):
        try:
            body = s.get(url, params={**params, "f": "json"}, timeout=180).json()
            if "error" not in body:
                return body
            err = body["error"]
        except Exception as e:
            err = e
        if attempt == 4:
            raise RuntimeError(f"{url}: {err}")
        time.sleep(2 ** attempt)


def centroid(rings):
    """Area-weighted centroid of the largest ring (lon, lat)."""
    best = None
    for ring in rings or []:
        a = cx = cy = 0.0
        for (x0, y0), (x1, y1) in zip(ring, ring[1:]):
            cross = x0 * y1 - x1 * y0
            a, cx, cy = a + cross, cx + (x0 + x1) * cross, cy + (y0 + y1) * cross
        if a and (best is None or abs(a) > abs(best[0])):
            best = (a, cx / (3 * a), cy / (3 * a))
    return (best[1], best[2]) if best else (None, None)


def run(county, limit=None):
    url = county.get("roll_url")
    s = requests.Session()
    s.headers["User-Agent"] = UA
    meta = get(s, url)
    fields = [f["name"] for f in meta["fields"] if f["type"] in TYPES and "(" not in f["name"]]
    schema = pa.schema([(f["name"], TYPES[f["type"]]) for f in meta["fields"] if f["name"] in fields]
                       + [("lon", pa.float64()), ("lat", pa.float64())])
    total = get(s, f"{url}/query", where="1=1", returnCountOnly="true")["count"]
    page = meta["maxRecordCount"]
    offsets = list(range(0, min(total, limit or total), page))
    print(f"  {total:,} rows, {len(offsets):,} pages of {page}", flush=True)

    def fetch(offset):
        body = get(s, f"{url}/query", where="1=1", outFields=",".join(fields), orderByFields="OBJECTID",
                   resultOffset=offset, resultRecordCount=page, returnGeometry="true", outSR=4326,
                   maxAllowableOffset=0.00001, geometryPrecision=6)
        rows = []
        for f in body["features"]:
            lon, lat = centroid((f.get("geometry") or {}).get("rings"))
            rows.append({**f["attributes"], "lon": lon, "lat": lat})
        return rows

    rows = []
    with ThreadPoolExecutor(county.get("scrape.concurrency", 4)) as pool:
        for k, part in enumerate(pool.map(fetch, offsets), 1):
            rows += part
            if k % 25 == 0:
                print(f"  {k}/{len(offsets)} pages, {len(rows):,} rows", flush=True)
    if not limit and len(rows) != total:
        raise RuntimeError(f"{len(rows):,} rows fetched, layer reports {total:,}")
    out = county.raw_dir / "raw.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema), out, compression="zstd")
    print(f"  {len(rows):,} rows -> {out}")


def year_values(county, s, apn):
    """Tax portal values for one parcel, or None when it has no bill."""
    r = s.get(county.get("year_check.url"), params={"apn": apn}, timeout=60)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    a = r.json().get("assessment")
    if not a:
        return None
    num = lambda k: float(str(a.get(k) or 0).replace(",", ""))
    return {"year": int(a["assessmentYear"][:4]), "land_assessed_value": num("land"),
            "improvement_assessed_value": num("improvements"), "other_assessed_value": num("personalProperty"),
            "exemptions": num("homeownerExemption") + num("otherExemptions")}
