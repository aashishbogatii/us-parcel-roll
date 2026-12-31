"""Ventura county parcel layer (Assessor values) + parcel coordinates -> raw.parquet; Assessor property search for the
roll-year check."""

import re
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


def download(county, s, url, fields=None):
    """Every row of an ArcGIS layer (attributes only) -> list of dicts, schema."""
    meta = get(s, url)
    keep = [f for f in meta["fields"] if f["type"] in TYPES and "(" not in f["name"] and (not fields or f["name"] in fields)]
    total = get(s, f"{url}/query", where="1=1", returnCountOnly="true")["count"]
    page = meta["maxRecordCount"]

    def fetch(offset):
        body = get(s, f"{url}/query", where="1=1", outFields=",".join(f["name"] for f in keep),
                   orderByFields=meta.get("objectIdField") or "OBJECTID", resultOffset=offset, resultRecordCount=page,
                   returnGeometry="false")
        return [f["attributes"] for f in body["features"]]

    with ThreadPoolExecutor(county.get("scrape.concurrency", 4)) as pool:
        rows = [r for part in pool.map(fetch, range(0, total, page)) for r in part]
    if len(rows) != total:
        raise RuntimeError(f"{url}: {len(rows):,} rows fetched, layer reports {total:,}")
    return rows, pa.schema([(f["name"], TYPES[f["type"]]) for f in keep])


def run(county, limit=None):
    s = requests.Session()
    s.headers["User-Agent"] = UA
    rows, schema = download(county, s, county.get("roll_url"))
    coords = {r["apn10"]: (r["lat"], r["lon"]) for r in download(county, s, county.get("coords_url"), {"apn10", "lat", "lon"})[0]}
    for r in rows:
        r["lat"], r["lon"] = coords.get(r["APN10"], (None, None))
    schema = schema.append(pa.field("lat", pa.float64())).append(pa.field("lon", pa.float64()))
    out = county.raw_dir / "raw.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema), out, compression="zstd")
    print(f"  {len(rows):,} rows ({sum(r['lat'] is not None for r in rows):,} with coordinates) -> {out}")


def search_values(page):
    """Assessor property search result -> yearcheck values, or None without a result."""
    text = " ".join(re.sub(r"<[^>]+>", " ", page).split())
    year = re.search(r"Value data is as of \w+ \d+, (\d{4})", text)
    if not year or "Land Value" not in text:
        return None
    value = lambda label: float((re.search(re.escape(label) + r" -?\s*([\d,]+)", text) or [None, "0"])[1].replace(",", ""))
    return {"year": int(year[1]), "land_assessed_value": value("Land Value"),
            "improvement_assessed_value": value("Improvement Value"), "other_assessed_value": 0.0, "exemptions": 0.0}


def year_values(county, s, apn):
    url = county.get("year_check.url")
    if not getattr(s, "form_token", None):
        page = s.get(url, timeout=60).text
        s.form_token = (re.search(r'name="token"[^>]*value="([^"]+)"', page) or re.search(r'value="([^"]+)"[^>]*name="token"', page))[1]
    r = s.post(url, timeout=60, data={"apn": apn, "street_nr": "", "street": "", "street_type": "", "token": s.form_token})
    r.raise_for_status()
    return search_values(r.text)
