"""San Diego raw.db (assessor roll search JSON) + parcels.parquet -> curated assessment.parquet."""

import json
import sqlite3
import zlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA

HOMEOWNER_MAX = 7000


def run(county):
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    db = sqlite3.connect(county.raw_dir / "raw.db")
    roll = {}
    for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        v = json.loads(zlib.decompress(body))
        if v.get("Assessment_year") == str(county.year):
            roll[apn] = v
    path = (county.inventory_dir / "arcgis_parcels.parquet").as_posix()
    arcgis = {a: values for a, *values in duckdb.execute(f"""
        SELECT apn, any_value(asr_land), any_value(asr_impr), any_value(asr_total), any_value(ownerocc) = 'Y'
        FROM read_parquet('{path}', hive_partitioning=false) GROUP BY apn""").fetchall()}
    rows = [row(p, roll.get(p["apn"]), arcgis.get(p["apn"]), county) for p in parcels]
    pq.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA), county.curated_file)
    print(f"  {len(rows):,} parcels ({len(roll):,} from the roll search, {len(rows) - len(roll):,} ArcGIS only) -> {county.curated_file}")


def row(parcel, v, arcgis, county):
    out = {"apn": parcel["apn"], "county_fips": county.county_fips, "address": parcel["address"],
           "lat": parcel["lat"], "lon": parcel["lon"]}
    land, improvement, total, owner_occupied = arcgis or (None, None, None, False)
    if v is None:    # not scraped or no roll search data: ArcGIS values, no exemptions
        return out | {"land_assessed_value": land, "improvement_assessed_value": improvement, "total_assessed_value": total}
    exemptions = v["Total_exemptions_value"] or 0
    homeowner = exemptions if owner_occupied and exemptions <= HOMEOWNER_MAX else 0    # one total; owner-occupied up to 7,000 = homeowners
    return out | {
        "land_assessed_value": v["Land_Value"],
        "improvement_assessed_value": v["Improvements_Value"],
        "other_assessed_value": (v["Fixtures_value"] or 0) + (v["Personal_property_value"] or 0),
        "total_assessed_value": v["Total_assessed_value"],
        "homeowner_exemption": homeowner,
        "other_exemption": exemptions - homeowner,
        "total_taxable_value": v["Net_taxable_value"],
    }
