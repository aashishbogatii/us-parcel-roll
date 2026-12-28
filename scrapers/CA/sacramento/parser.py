"""Sacramento raw.db + parcels.parquet -> curated assessment.parquet."""

import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA


def run(county):
    parcels = {p["apn"]: p for p in pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()}
    db = sqlite3.connect(county.raw_dir / "raw.db")
    rows, n = [], 0
    with pq.ParquetWriter(county.curated_file, CURATED_SCHEMA) as out:
        for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
            v = json.loads(zlib.decompress(body))
            if v["RollYear"] != str(county.year):
                continue
            rows.append(row(apn, v, parcels.get(apn, {}), county))
            n += 1
            if len(rows) == 10_000:
                out.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA))
                rows = []
        out.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA))
    print(f"  {n:,} parcels -> {county.curated_file}")


def row(apn, v, parcel, county):
    other = (v["PersonalProperty"] or 0) + (v["Fixtures"] or 0)
    total = (v["Land"] or 0) + (v["Structure"] or 0) + other
    homeowner, other_exemption = v["HomeOwnerExemption"] or 0, v["OtherExemption"] or 0
    return {
        "apn": apn,
        "county_fips": county.county_fips,
        "address": parcel.get("address"),
        "lat": parcel.get("lat"),
        "lon": parcel.get("lon"),
        "land_assessed_value": v["Land"],
        "improvement_assessed_value": v["Structure"],
        "other_assessed_value": other,
        "total_assessed_value": total,
        "homeowner_exemption": homeowner,
        "other_exemption": other_exemption,
        "total_taxable_value": total - homeowner - other_exemption,
    }
