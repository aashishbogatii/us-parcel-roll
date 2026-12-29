"""OC legal lots FeatureServer -> legal_lots.parquet (lots + polygon) and parcels.parquet (one row per APN)."""

import json
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests

FIELDS = ["AssessmentNo", "SiteAddress", "SiteCityState", "SiteZip5", "GPLU_CODE", "GPLU_DESC", "ZC_DETAIL", "ZC_DESCR"]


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
    page = get(url, f="json")["maxRecordCount"]
    n = get(f"{url}/query", where="1=1", returnCountOnly="true", f="json")["count"]
    print(f"  {n:,} legal lots, {-(-n // page):,} pages of {page}")

    def fetch(offset):
        features = get(f"{url}/query", where="1=1", outFields=",".join(FIELDS), orderByFields="OBJECTID",
                       resultOffset=offset, resultRecordCount=page, outSR=4326, geometryPrecision=6, f="geojson")["features"]
        return [{**f["properties"], "geometry": json.dumps(f["geometry"]) if f["geometry"] else None} for f in features]

    schema = pa.schema([(f, pa.string()) for f in FIELDS] + [("geometry", pa.string())])
    with ThreadPoolExecutor(county.get("parcels.concurrency", 4)) as pool:
        rows = [r for page_rows in pool.map(fetch, range(0, n, page)) for r in page_rows]
    lots = folder / "legal_lots.parquet"
    pq.write_table(pa.Table.from_pylist([{k: (None if v is None else str(v)) for k, v in r.items()} for r in rows], schema),
                   lots, compression="zstd")
    print(f"  {len(rows):,} lots -> {lots}")

    out = folder / "parcels.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""
        COPY (
            SELECT apn, any_value(address) AS address, any_value(ST_Y(pt)) AS lat, any_value(ST_X(pt)) AS lon,
                   any_value(land_use) AS land_use, any_value(zoning) AS zoning
            FROM (
                SELECT replace(AssessmentNo, '-', '') AS apn,
                       CASE WHEN nullif(trim(SiteAddress), '') IS NOT NULL
                             AND upper(trim(SiteAddress)) NOT IN ('SITUS NA', 'NO SITUS')
                            THEN trim(concat_ws(' ', SiteAddress, SiteCityState, nullif(SiteZip5, '00000')))
                       END AS address,
                       ST_PointOnSurface(ST_GeomFromGeoJSON(geometry)) AS pt,    -- a point inside the lot
                       nullif(trim(GPLU_DESC), '') AS land_use, nullif(trim(ZC_DETAIL), '') AS zoning
                FROM read_parquet('{lots.as_posix()}') WHERE nullif(trim(AssessmentNo), '') IS NOT NULL
            )
            GROUP BY apn
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    count, with_address = con.execute(f"SELECT count(*), count(address) FROM '{out.as_posix()}'").fetchone()
    print(f"  {count:,} parcels ({with_address:,} with an address) -> {out}")
