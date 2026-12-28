"""SANDAG parcels ArcGIS layer (all fields, no geometry) -> arcgis_parcels.parquet and parcels.parquet."""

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


def run(county):
    download(county)
    parcel_list(county)


def download(county):
    """All fields of the ArcGIS layer, in parts of 100 pages (resumable), merged into arcgis_parcels.parquet."""
    url, out, threads = county.get("parcels.source_url"), county.inventory_dir / "arcgis_parcels.parquet", county.get("parcels.concurrency", 4)
    meta = requests.get(url, params={"f": "json"}, timeout=60).json()
    oid = meta["objectIdField"]
    fields = [f for f in meta["fields"] if f["type"] in TYPES and "(" not in f["name"]]
    schema = pa.schema([(f["name"], TYPES[f["type"]]) for f in fields])
    page = meta["maxRecordCount"]
    stats = requests.get(f"{url}/query", timeout=120, params={"where": "1=1", "f": "json", "outStatistics": json.dumps([
        {"statisticType": "min", "onStatisticField": oid, "outStatisticFieldName": "lo"},
        {"statisticType": "max", "onStatisticField": oid, "outStatisticFieldName": "hi"}])}).json()
    lo, hi = stats["features"][0]["attributes"]["lo"], stats["features"][0]["attributes"]["hi"]
    pages = [(a, min(a + page - 1, hi)) for a in range(lo, hi + 1, page)]
    parts = [pages[i:i + PAGES_PER_PART] for i in range(0, len(pages), PAGES_PER_PART)]
    part_file = lambda part: out.parent / f"_part_{part[0][0]}.parquet"
    todo = [p for p in parts if not part_file(p).exists()]
    print(f"  {len(pages):,} pages of {page}, {sum(map(len, todo)):,} to fetch")

    def fetch(a_b):
        a, b = a_b
        params = {"where": f"{oid} BETWEEN {a} AND {b}", "outFields": ",".join(schema.names),
                  "returnGeometry": "false", "f": "json"}
        for attempt in range(5):
            try:
                r = requests.get(f"{url}/query", params=params, timeout=180)
                if r.status_code in (429, 503):    # rate limited
                    time.sleep(5 * 2 ** attempt)
                    continue
                return [f["attributes"] for f in r.json()["features"]]
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(2 ** attempt)
        raise RuntimeError(f"pages {a}-{b}: still rate limited; run again later")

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
    """parcels.parquet: apn, address, lat, lon, has_value (ArcGIS total > 0), one row per APN."""
    full, out = county.inventory_dir / "arcgis_parcels.parquet", county.inventory_dir / "parcels.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""
        COPY (
            SELECT apn,
                   nullif(trim(concat_ws(' ',
                       nullif(situs_address, 0), nullif(situs_fraction, ''), nullif(situs_pre_dir, ''),
                       nullif(trim(situs_street), ''), nullif(situs_suffix, ''), nullif(situs_post_dir, ''),
                       nullif(trim(situs_suite), ''), nullif(trim(situs_community), ''),
                       CASE WHEN nullif(trim(situs_street), '') IS NOT NULL THEN 'CA' END,
                       left(situs_zip, 5))), '') AS address,
                   ST_Y(pt) AS lat, ST_X(pt) AS lon, coalesce(asr_total, 0) > 0 AS has_value
            FROM (SELECT *, ST_Transform(ST_Point(x_coord, y_coord), 'EPSG:2230', 'EPSG:4326', always_xy := true) AS pt
                  FROM read_parquet('{full.as_posix()}', hive_partitioning=false) WHERE apn IS NOT NULL)
            QUALIFY row_number() OVER (PARTITION BY apn ORDER BY asr_total DESC NULLS LAST) = 1
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    n, with_value = con.execute(f"SELECT count(*), count(*) FILTER (has_value) FROM '{out.as_posix()}'").fetchone()
    print(f"  {n:,} parcels ({with_value:,} with a value) -> {out}")
