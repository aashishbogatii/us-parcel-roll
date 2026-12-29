"""OC raw.db (assessed value lookup) + parcels -> curated parcels, assessments_final."""

import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema

HOMEOWNER = "7"    # homeowners' exemption


def run(county):
    fips = county.county_fips
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    values = {}
    for apn, body in sqlite3.connect(county.raw_dir / "raw.db").execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        rec = json.loads(zlib.decompress(body))
        if rec["year"] == str(county.year):
            values[apn] = rec["data"]
    schema.write(pa.Table.from_pylist([
        {"apn": p["apn"], "county_fips": fips, "address": p.get("address"), "lat": p.get("lat"), "lon": p.get("lon"),
         "land_use": p.get("land_use"), "zoning": p.get("zoning")} for p in parcels], schema.PARCELS),
        schema.PARCELS, county.curated("parcels"))
    schema.write(pa.Table.from_pylist([row(p["apn"], values.get(p["apn"]), fips) for p in parcels], schema.ASSESSMENTS),
                 schema.ASSESSMENTS, county.curated("assessments_final"))
    print(f"  {len(parcels):,} parcels, {len(values):,} with 2026 values")


def row(apn, d, fips):
    out = {"apn": apn, "county_fips": fips}
    if d is None:
        return out
    exemption = d["exemption_amount"] or 0
    is_homeowner = d["exemption_type"] == HOMEOWNER
    return out | {
        "land_assessed_value": d["land_value"],    # API field name
        "improvement_assessed_value": d["improvement"],
        "other_assessed_value": (d["other_improvement"] or 0) + (d["personal_property"] or 0),
        "total_assessed_value": d["gross_value"],
        "homeowner_exemption": exemption if is_homeowner else 0,
        "other_exemption": 0 if is_homeowner else exemption,
        "total_taxable_value": d["gross_value"] - exemption,
    }
