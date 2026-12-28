"""OC raw.db -> curated assessment.parquet."""

import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA

HOMEOWNER = "7"    # homeowners' exemption


def run(county):
    parcels = {p["apn"]: p for p in pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()}
    db = sqlite3.connect(county.raw_dir / "raw.db")
    rows, n = [], 0
    with pq.ParquetWriter(county.curated_file, CURATED_SCHEMA) as out:
        for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
            rec = json.loads(zlib.decompress(body))
            if rec["year"] != str(county.year):
                continue
            rows.append(row(apn, rec["data"], parcels.get(apn, {}), county))
            n += 1
            if len(rows) == 10_000:
                out.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA))
                rows = []
        out.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA))
    print(f"  {n:,} parcels -> {county.curated_file}")


def row(apn, d, parcel, county):
    exemption = d["exemption_amount"] or 0
    is_homeowner = d["exemption_type"] == HOMEOWNER
    return {
        "apn": apn,
        "county_fips": county.county_fips,
        "address": parcel.get("address"),
        "lat": parcel.get("lat"),
        "lon": parcel.get("lon"),
        "land_assessed_value": d["land_assessed_value"],
        "improvement_assessed_value": d["improvement"],
        "other_assessed_value": (d["other_improvement"] or 0) + (d["personal_property"] or 0),
        "total_assessed_value": d["gross_value"],
        "homeowner_exemption": exemption if is_homeowner else 0,
        "other_exemption": 0 if is_homeowner else exemption,
        "total_taxable_value": d["gross_value"] - exemption,
    }
