"""San Joaquin raw.db (tax bill sections) + parcels.parquet -> curated assessment.parquet."""

import re
import sqlite3
import zlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA

FIELDS = ["ASMT", "FiscalYearFrom", "BilMarketLandValue", "BilFixedImprValue", "BilGrowingImprValue",
          "BilStructuralImprValue", "BilPersonalPropValue", "BilPersonalPropMHValue", "ValueDescExempt1",
          "BilledExemptionAmt1", "ValueDescExempt2", "BilledExemptionAmt2", "NETVALUE", "TOTALTAX"]
SPAN = re.compile(r'id="(' + "|".join(FIELDS) + r')"[^>]*>([^<]*)<')


def run(county):
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    db = sqlite3.connect(county.raw_dir / "raw.db")
    bills = {}
    for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        v = dict(SPAN.findall(zlib.decompress(body).decode()))
        if v.get("ASMT", "").replace("-", "") != apn:    # another parcel's bill
            continue
        if v.get("FiscalYearFrom", str(county.year)) == str(county.year):    # older rows have no year; raw.db is per year
            bills[apn] = v
    path = (county.inventory_dir / "arcgis_parcels.parquet").as_posix()
    arcgis = {a: values for a, *values in duckdb.execute(f"""
        SELECT MPTS_ASMT_NUMBER, any_value(LAND_VALUE), any_value(STRUCTURE_VALUE + TREE_VINE_VALUE),
               any_value(FIXED_EQUIP_VALUE + PERS_PROP_VALUE)
        FROM '{path}' WHERE VALUE_ROLL_YEAR = '{county.year}' GROUP BY 1""").fetchall()}
    rows = [row(p, bills.get(p["apn"]), arcgis.get(p["apn"]), county) for p in parcels]
    pq.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA), county.curated_file)
    arcgis_only = sum(r["apn"] in arcgis and r["apn"] not in bills for r in rows)
    print(f"  {len(rows):,} parcels ({len(bills):,} with a bill, {arcgis_only:,} ArcGIS only) -> {county.curated_file}")


def number(text):
    """'$1,519.77' / '-7000' / '' -> float or None"""
    text = (text or "").replace("$", "").replace(",", "").strip()
    return float(text) if text else None


def row(parcel, v, arcgis, county):
    out = {"apn": parcel["apn"], "county_fips": county.county_fips, "address": parcel["address"],
           "lat": parcel["lat"], "lon": parcel["lon"]}
    if v is None:    # no bill: ArcGIS values, no exemptions or tax
        if arcgis is None:
            return out
        land, improvement, other = arcgis
        return out | {"land_assessed_value": land, "improvement_assessed_value": improvement, "other_assessed_value": other,
                       "total_assessed_value": (land or 0) + (improvement or 0) + (other or 0)}
    billed = lambda name: number(v.get(f"Bil{name}")) or 0.0
    land = billed("MarketLandValue")
    improvement = billed("StructuralImprValue") + billed("GrowingImprValue")
    other = billed("FixedImprValue") + billed("PersonalPropValue") + billed("PersonalPropMHValue")
    homeowner = other_exemption = 0.0
    for i in (1, 2):
        amount = -(number(v.get(f"BilledExemptionAmt{i}")) or 0.0)    # exemptions are negative; a positive amount reverses one
        if "HOMEOWNER" in v.get(f"ValueDescExempt{i}", "").upper():
            homeowner += amount
        else:
            other_exemption += amount
    return out | {
        "land_assessed_value": land,
        "improvement_assessed_value": improvement,
        "other_assessed_value": other,
        "total_assessed_value": land + improvement + other,
        "homeowner_exemption": homeowner,
        "other_exemption": other_exemption,
        "total_taxable_value": number(v.get("NETVALUE")),
        "total_tax": number(v.get("TOTALTAX")),
    }
