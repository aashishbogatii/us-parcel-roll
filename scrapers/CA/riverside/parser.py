"""Riverside raw.db (ValueHistory JSON) + ArcGIS layers -> curated parcels, assessments, characteristics."""

import json
import sqlite3
import zlib

import duckdb
import pyarrow as pa

from parcelroll import schema

YES = {"1": True, "Y": True, "YES": True, "0": False, "N": False, "NO": False}


def run(county):
    fips = county.county_fips
    inv = lambda name: f"read_parquet('{(county.inventory_dir / f'{name}.parquet').as_posix()}', hive_partitioning = false)"
    con = duckdb.connect()
    parcels = con.sql(f"SELECT apn, address, lat, lon, land_use, acreage FROM {inv('parcels')}").fetchall()
    db = sqlite3.connect(county.raw_dir / "raw.db")
    values = {apn: v for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'")
              if (v := annual_values(json.loads(zlib.decompress(body)), county.year))}
    schema.write(pa.Table.from_pylist([
        {"apn": apn, "county_fips": fips, "address": address, "lat": lat, "lon": lon, "land_use": land_use,
         "lot_sqft": round(acreage * 43560) if acreage else None}
        for apn, address, lat, lon, land_use, acreage in parcels], schema.PARCELS), schema.PARCELS, county.curated("parcels"))
    schema.write(pa.Table.from_pylist([assessment(apn, fips, values.get(apn)) for apn, *_ in parcels], schema.ASSESSMENTS),
                 schema.ASSESSMENTS, county.curated("assessments"))

    rows = con.sql(f"""
        SELECT PIN AS apn, row_number() OVER (PARTITION BY PIN ORDER BY BUILDING_ID) AS building_number,
               nullif(trim(DESIGN_TYPE), '') AS building_type, nullif(YEAR_BUILT, 0) AS year_built,
               nullif(NUMBER_OF_STORIES, 0) AS stories, nullif(LIVING_AREA, 0) AS living_area_sqft,
               nullif(BEDROOM_COUNT, 0) AS bedrooms, nullif(BATH_COUNT, 0) AS bathrooms,
               nullif(trim(QUALITY_CODE), '') AS grade, nullif(GARAGE_SIZE, 0) AS garage_sqft, upper(trim(HAS_POOL)) AS pool,
               CASE WHEN coalesce(LIVING_AREA, 0) = 0 THEN nullif(ACTUAL_AREA, 0) END AS building_sqft,
               CASE trim(CENTRAL_HEATING) WHEN 'Yes' THEN 'Central heating' WHEN 'No' THEN 'No central heating' END AS heating,
               CASE trim(CENTRAL_COOLING) WHEN 'Yes' THEN 'Central A/C' WHEN 'No' THEN 'No central A/C' END AS cooling,
               nullif(nullif(trim(ROOF_TYPE), ''), 'Unknown') AS roof_type, nullif(CARPORT_SIZE, 0) AS carport_sqft,
               CASE trim(HAS_FIREPLACE) WHEN 'Yes' THEN 1 WHEN 'No' THEN 0 END AS fireplaces    -- yes/no only: 1 = has one
        FROM {inv('property_char')} WHERE PIN IS NOT NULL ORDER BY apn, building_number""").fetchall()
    cols = ["apn", "building_number", "building_type", "year_built", "stories", "living_area_sqft", "bedrooms", "bathrooms",
            "grade", "garage_sqft", "pool", "building_sqft", "heating", "cooling", "roof_type", "carport_sqft", "fireplaces"]
    chars = [dict(zip(cols, r)) | {"county_fips": fips} for r in rows]
    for c in chars:
        c["pool"] = YES.get(c["pool"] or "")
    schema.write(pa.Table.from_pylist(chars, schema.CHARACTERISTICS), schema.CHARACTERISTICS, county.curated("characteristics"))
    print(f"  {len(parcels):,} parcels, {len(values):,} with 2026 values")


def annual_values(j, year):
    """Values of the parcel's real property assessment for the roll year: {'land': .., 'impr': .., ...}, or None.

    A PIN also lists tenants' business property accounts (personal property, fixtures, sometimes tenant structures).
    The real property record is the one with land (else structures); if several (corrections), the newest non-void.
    Exemptions missing from the history (net lower than values minus listed exemptions) count as other exemption.
    """
    norm = lambda s: " ".join((s or "").split())    # "Personal  Property" -> "Personal Property"
    rows = [(norm(d.get("ValueTypeClassDescr")), norm(d.get("ValueTypeDescr")), norm(d.get("Attribute1Formatted")), d)
            for d in j["detail"]]
    annual = [r for r in j["records"] if r["taxyear"] == year and r["eventtype"] == "Annual" and norm(r.get("asmttype")) != "Void"]
    has = lambda r, parts: any(kind == "Assessed" and name == "Roll Value" and part in parts and d.get(str(r["asmtid"]))
                               for kind, name, part, d in rows)
    real = [r for r in annual if has(r, ("Land",))] or [r for r in annual if has(r, ("Structures", "Living Improvements"))]
    if not real:
        return None
    key = str(max(r["asmtid"] for r in real))
    out = dict.fromkeys(["land", "impr", "other", "hox", "oex"], 0.0) | {"net": None}
    for kind, name, part, d in rows:
        amount = d.get(key)
        if amount is None:
            continue
        if kind == "Assessed" and name == "Roll Value":
            if part == "Land":
                out["land"] += amount
            elif part in ("Structures", "Living Improvements"):
                out["impr"] += amount
            elif part in ("Personal Property", "Trade Fixtures"):
                out["other"] += amount
        elif kind == "Exemption":
            out["hox" if "Homeowner" in name else "oex"] += abs(amount)
        elif kind == "Taxable" and name == "Net Taxable Value":
            out["net"] = amount
    if out["net"] is not None:
        out["oex"] += max(0.0, out["land"] + out["impr"] + out["other"] - out["hox"] - out["oex"] - out["net"])
    return out


def assessment(apn, fips, v):
    out = {"apn": apn, "county_fips": fips}
    if v is None:    # no assessment for the roll year
        return out
    return out | {"land_assessed_value": v["land"], "improvement_assessed_value": v["impr"],
                  "other_assessed_value": v["other"], "total_assessed_value": v["land"] + v["impr"] + v["other"],
                  "homeowner_exemption": v["hox"], "other_exemption": v["oex"], "total_taxable_value": v["net"]}
