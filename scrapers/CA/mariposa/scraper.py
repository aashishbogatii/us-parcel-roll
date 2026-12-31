"""Mariposa Assessor ArcGIS parcel layer and related tables -> raw/<name>.parquet."""

import time

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from parcelroll.scrape import UA
from scrapers.CA.megabyte import year_values  # noqa: F401  (roll-year check: Megabyte tax bill)

TYPES = {"esriFieldTypeOID": pa.int64(), "esriFieldTypeInteger": pa.int64(), "esriFieldTypeSmallInteger": pa.int64(),
         "esriFieldTypeDouble": pa.float64(), "esriFieldTypeString": pa.string(), "esriFieldTypeDate": pa.int64()}


def get(s, url, **params):
    for attempt in range(5):
        try:
            r = s.get(url, params={**params, "f": "json"}, timeout=180)
            body = r.json()
            if "error" not in body:
                return body
            err = body["error"]
        except Exception as e:
            err = e
        if attempt == 4:
            raise RuntimeError(f"{url}: {err}")
        time.sleep(2 ** attempt)


def run(county, limit=None):
    base = county.get("roll_url")
    s = requests.Session()
    s.headers["User-Agent"] = UA
    for name, layer in county.get("layers").items():
        url = f"{base}/{layer}"
        meta = get(s, url)
        fields = [f for f in meta["fields"] if f["type"] in TYPES]
        schema = pa.schema([(f["name"], TYPES[f["type"]]) for f in fields])
        polygons = meta.get("geometryType") == "esriGeometryPolygon"
        if polygons:    # centroid of each parcel polygon, WGS84
            schema = schema.append(pa.field("lon", pa.float64())).append(pa.field("lat", pa.float64()))
        expected = get(s, f"{url}/query", where="1=1", returnCountOnly="true")["count"]
        page, rows = meta["maxRecordCount"], []
        while True:
            body = get(s, f"{url}/query", where="1=1", outFields=",".join(f["name"] for f in fields),
                       orderByFields="OBJECTID", resultOffset=len(rows), resultRecordCount=page,
                       returnGeometry="false", **({"returnCentroid": "true", "outSR": 4326} if polygons else {}))
            for f in body["features"]:
                row = f["attributes"]
                if polygons:
                    c = f.get("centroid") or {}
                    row["lon"], row["lat"] = c.get("x"), c.get("y")
                rows.append(row)
            if not body["features"] or not body.get("exceededTransferLimit") or (limit and len(rows) >= limit):
                break
        if not limit and len(rows) != expected:
            raise RuntimeError(f"{name}: {len(rows):,} rows fetched, layer reports {expected:,}")
        out = county.raw_dir / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema), out, compression="zstd")
        print(f"  {name}: {len(rows):,} rows -> {out}", flush=True)
