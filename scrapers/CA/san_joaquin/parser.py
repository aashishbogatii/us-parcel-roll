"""San Joaquin raw.db (tax bills) + ArcGIS -> curated parcels, assessments_final, characteristics."""

import re
import sqlite3
import zlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema

FIELDS = ["ASMT", "FiscalYearFrom", "BilMarketLandValue", "BilFixedImprValue", "BilGrowingImprValue",
          "BilStructuralImprValue", "BilPersonalPropValue", "BilPersonalPropMHValue", "ValueDescExempt1",
          "BilledExemptionAmt1", "ValueDescExempt2", "BilledExemptionAmt2", "NETVALUE", "TOTALTAX"]
SPAN = re.compile(r'id="(' + "|".join(FIELDS) + r')"[^>]*>([^<]*)<')


def run(county):
    fips = county.county_fips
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
    arcgis = {r[0]: r[1:] for r in duckdb.sql(f"""
        SELECT MPTS_ASMT_NUMBER, LAND_VALUE, STRUCTURE_VALUE + TREE_VINE_VALUE, FIXED_EQUIP_VALUE + PERS_PROP_VALUE,
               VALUE_ROLL_YEAR = '{county.year}', LANDSIZE_SQFT, USECODE, DESCRIPTION, TRA, YEAR_BUILT, STORIES,
               TOTALLIV_AREA, BEDROOMS, BATHROOM_WHOLE, BATHROOM_HALF, FIREPLACE, POOL_SPA, GARAGE, QCS, NUMBER_UNITS
        FROM read_parquet('{path}', hive_partitioning = false) WHERE MPTS_ASMT_NUMBER IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY MPTS_ASMT_NUMBER ORDER BY TOTALLIV_AREA DESC NULLS LAST) = 1""").fetchall()}
    out = {"parcels": [], "assessments_final": [], "characteristics": []}
    for p in parcels:
        a = arcgis.get(p["apn"])
        land, impr, other, this_year, lot, use, use_desc, tra, *chars = a or (None,) * 20
        out["parcels"].append({"apn": p["apn"], "county_fips": fips, "address": p["address"], "lat": p["lat"], "lon": p["lon"],
                               "lot_sqft": lot or None, "land_use_code": text(use), "land_use": text(use_desc),
                               "tax_rate_area": text(tra)})
        out["assessments_final"].append(row(p["apn"], bills.get(p["apn"]), (land, impr, other) if this_year else None, fips))
        if a and (chars[2] or chars[3] or whole(chars[9])):
            out["characteristics"].append(building(p["apn"], fips, county.year + 1, *chars))
    for name, s in (("parcels", schema.PARCELS), ("assessments_final", schema.ASSESSMENTS),
                    ("characteristics", schema.CHARACTERISTICS)):
        schema.write(pa.Table.from_pylist(out[name], s), s, county.curated(name))
    arcgis_only = sum(1 for p in parcels if p["apn"] in arcgis and p["apn"] not in bills)
    print(f"  {len(parcels):,} parcels ({len(bills):,} with a bill, {arcgis_only:,} ArcGIS values only)")


def text(value):
    value = str(value or "").strip()
    return value or None


def whole(value):
    """'2005' / '1' / '0 - None' / '2G' -> int from the leading digits, or None."""
    digits = re.match(r"\s*(\d+)", str(value or ""))
    return int(digits.group(1)) if digits else None


def building(apn, fips, last_year, year_built, stories, living, beds, full, half, fireplace, pool_spa, garage, quality, units):
    pool = text(pool_spa)    # N = none, S = spa only; GP / PS / GPS / VP ... = pool
    garage = text(garage)    # 2G = 2-car garage; 0 / N = none; CP = carport only
    return {"apn": apn, "county_fips": fips, "building_number": 1,
            "year_built": whole(year_built) if 1800 < (whole(year_built) or 0) <= last_year else None,    # 2109 = typo
            "stories": stories or None, "living_sqft": living or None, "bedrooms": beds or None,
            "bathrooms": (full or 0) + 0.5 * (half or 0) if (full or half) else None,
            "fireplaces": whole(fireplace), "pool": None if pool is None else "P" in pool,
            "garage_spaces": 0 if garage in ("0", "N") else whole(garage) if garage and garage.endswith("G") else None,
            "grade": text(quality), "units": whole(units) or None}


def number(text):
    """'$1,519.77' / '-7000' / '' -> float or None"""
    text = (text or "").replace("$", "").replace(",", "").strip()
    return float(text) if text else None


def row(apn, v, arcgis, fips):
    out = {"apn": apn, "county_fips": fips}
    if v is None:    # no bill: ArcGIS values (roll year only), no exemptions or tax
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
