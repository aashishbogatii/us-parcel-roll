"""Placer Public_Parcels ArcGIS layer -> public_parcels.parquet (all fields + polygon) and parcels.parquet."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests

TYPES = {
    "esriFieldTypeOID": pa.int64(), "esriFieldTypeInteger": pa.int64(), "esriFieldTypeSmallInteger": pa.int64(),
    "esriFieldTypeDouble": pa.float64(), "esriFieldTypeSingle": pa.float64(), "esriFieldTypeString": pa.string(),
    "esriFieldTypeDate": pa.int64(), "esriFieldTypeGUID": pa.string(), "esriFieldTypeGlobalID": pa.string(),
}


def get(url, **params):
    """GET json, retrying 429/503 and network errors."""
    for attempt in range(5):
        try:
            r = requests.get(url, params=params, timeout=180)
            if r.status_code not in (429, 503):
                return r.json()
        except Exception:
            if attempt == 4:
                raise
        time.sleep(5 * 2 ** attempt)
    raise RuntimeError(f"{url}: still rate limited; run again later")


def run(county):
    url, folder = county.get("parcels.source_url"), county.inventory_dir
    meta = get(url, f="json")
    oid = meta["objectIdField"]
    fields = [f for f in meta["fields"] if f["type"] in TYPES]
    schema = pa.schema([(f["name"], TYPES[f["type"]]) for f in fields] + [("geometry", pa.string())])
    stats = get(f"{url}/query", where="1=1", f="json", outStatistics=json.dumps([
        {"statisticType": "min", "onStatisticField": oid, "outStatisticFieldName": "lo"},
        {"statisticType": "max", "onStatisticField": oid, "outStatisticFieldName": "hi"}]))
    lo, hi = stats["features"][0]["attributes"]["lo"], stats["features"][0]["attributes"]["hi"]
    page = meta["maxRecordCount"]
    pages = [(a, min(a + page - 1, hi)) for a in range(lo, hi + 1, page)]
    print(f"  {len(pages):,} pages of {page}")

    def fetch(a_b):
        features = get(f"{url}/query", where=f"{oid} BETWEEN {a_b[0]} AND {a_b[1]}", outFields="*",
                       outSR=4326, geometryPrecision=6, f="geojson")["features"]
        return [{**f["properties"], "geometry": json.dumps(f["geometry"]) if f["geometry"] else None} for f in features]

    with ThreadPoolExecutor(county.get("parcels.concurrency", 4)) as pool:
        rows = [r for page_rows in pool.map(fetch, pages) for r in page_rows]
    full = folder / "public_parcels.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema), full, compression="zstd")
    print(f"  {len(rows):,} parcels -> {full}")
    build(county)


def build(county):
    """public_parcels.parquet -> parcels.parquet, one row per assessment."""
    folder = county.inventory_dir
    full = folder / "public_parcels.parquet"
    out = folder / "parcels.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""
        COPY (
            SELECT Asmt AS apn, nullif(trim(SitusAddressFull), '') AS address,
                   ST_Y(pt) AS lat, ST_X(pt) AS lon, TaxableX = 1 AS taxable,
                   nullif(trim(UseCode), '') AS land_use_code, nullif(trim(UseCodeName), '') AS land_use,
                   LandValue::DOUBLE AS land, Structure::DOUBLE AS improvement    -- fallback when there is no page
            FROM (SELECT *, ST_PointOnSurface(ST_GeomFromGeoJSON(geometry)) AS pt
                  FROM '{full.as_posix()}' WHERE Asmt IS NOT NULL)
            QUALIFY row_number() OVER (PARTITION BY Asmt ORDER BY geometry IS NULL) = 1
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    n, taxable = con.execute(f"SELECT count(*), count(*) FILTER (taxable) FROM '{out.as_posix()}'").fetchone()
    print(f"  {n:,} parcels ({taxable:,} taxable) -> {out}")
