"""Riverside OpenData/Assessor layers -> <name>.parquet (all fields + polygon), parcels.parquet; tables (characteristics)."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests

PAGES_PER_PART = 100
TYPES = {
    "esriFieldTypeOID": pa.int64(), "esriFieldTypeInteger": pa.int64(), "esriFieldTypeSmallInteger": pa.int64(),
    "esriFieldTypeDouble": pa.float64(), "esriFieldTypeSingle": pa.float64(), "esriFieldTypeString": pa.string(),
    "esriFieldTypeDate": pa.int64(),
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
    for name, layer in {**county.get("parcels.layers"), **county.get("parcels.tables", {})}.items():
        out = county.inventory_dir / f"{name}.parquet"
        print(f"  {name} (layer {layer})")
        download(f"{county.get('parcels.source_url')}/{layer}", out, county.get("parcels.concurrency", 4))
    parcel_list(county)


def download(url, out, threads):
    """All fields + polygon (GeoJSON, lat/lon), in parts of 100 pages (resumable)."""
    meta = get(url, f="json")
    oid = next(f["name"] for f in meta["fields"] if f["type"] == "esriFieldTypeOID")    # MapServer: no objectIdField
    fields = [f for f in meta["fields"] if f["type"] in TYPES and "(" not in f["name"]]
    schema = pa.schema([(f["name"], TYPES[f["type"]]) for f in fields] + [("geometry", pa.string())])
    page = meta["maxRecordCount"]
    stats = get(f"{url}/query", where="1=1", f="json", outStatistics=json.dumps([
        {"statisticType": "min", "onStatisticField": oid, "outStatisticFieldName": "lo"},
        {"statisticType": "max", "onStatisticField": oid, "outStatisticFieldName": "hi"}]))
    lo, hi = stats["features"][0]["attributes"]["lo"], stats["features"][0]["attributes"]["hi"]
    pages = [(a, min(a + page - 1, hi)) for a in range(lo, hi + 1, page)]
    parts = [pages[i:i + PAGES_PER_PART] for i in range(0, len(pages), PAGES_PER_PART)]
    part_file = lambda part: out.parent / f"_{out.stem}_{part[0][0]}.parquet"
    todo = [p for p in parts if not part_file(p).exists()]
    print(f"  {len(pages):,} pages of {page}, {sum(map(len, todo)):,} to fetch")

    def fetch(a_b):
        where, out_fields = f"{oid} BETWEEN {a_b[0]} AND {a_b[1]}", ",".join(f["name"] for f in fields)
        if meta.get("type") == "Table":    # tables have no geometry; geojson with outSR is rejected
            return [{**f["attributes"], "geometry": None} for f in get(f"{url}/query", where=where, outFields=out_fields, f="json")["features"]]
        features = get(f"{url}/query", where=where, outFields=out_fields, outSR=4326, geometryPrecision=6, f="geojson")["features"]
        return [{**f["properties"], "geometry": json.dumps(f["geometry"]) if f["geometry"] else None} for f in features]

    with ThreadPoolExecutor(threads) as pool:
        for k, part in enumerate(todo, 1):
            rows = [r for page_rows in pool.map(fetch, part) for r in page_rows]
            pq.write_table(pa.Table.from_pylist(rows, schema), part_file(part))
            print(f"  part {k}/{len(todo)}: {len(rows):,} rows", flush=True)

    with pq.ParquetWriter(out, schema, compression="zstd") as w:
        for p in parts:
            w.write_table(pq.read_table(part_file(p)))
            part_file(p).unlink()
    print(f"  -> {out}")


def parcel_list(county):
    """parcels.parquet: apn, address, lat, lon, land_use, acreage; parcels + condos, one row per APN (polygon preferred)."""
    layers = " UNION ALL BY NAME ".join(
        f"SELECT * FROM read_parquet('{(county.inventory_dir / f'{name}.parquet').as_posix()}', hive_partitioning=false)"
        for name in county.get("parcels.layers"))
    out = county.inventory_dir / "parcels.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""
        COPY (
            SELECT apn, address, ST_Y(pt) AS lat, ST_X(pt) AS lon, land_use, acreage
            FROM (
                SELECT APN AS apn, nullif(trim(CLASS_CODE), '') AS land_use, ACREAGE AS acreage,
                       CASE WHEN nullif(trim(STREET_NAME), '') IS NOT NULL THEN regexp_replace(trim(concat_ws(' ',
                           nullif(STREET_NUMBER, 0), STREET_PREDIRECTION, STREET_NAME, STREET_TYPE, STREET_SUFFIX,
                           UNIT_NUMBER, CITY, 'CA', ZIP_CODE)), ' +', ' ', 'g') END AS address,
                       ST_PointOnSurface(ST_GeomFromGeoJSON(geometry)) AS pt, geometry
                FROM ({layers}) WHERE APN IS NOT NULL
            )
            QUALIFY row_number() OVER (PARTITION BY apn ORDER BY geometry IS NULL, address IS NULL) = 1
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    n = con.execute(f"SELECT count(*) FROM '{out.as_posix()}'").fetchone()[0]
    print(f"  {n:,} parcels -> {out}")
