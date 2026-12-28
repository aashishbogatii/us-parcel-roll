"""San Diego raw.db (roll search) + SANDAG ArcGIS -> curated parcels, assessments_final, characteristics, sales."""

import json
import sqlite3
import zlib
from datetime import date

import duckdb
import pyarrow as pa

from parcelroll import schema

HOMEOWNER_MAX = 7000


def number(text):
    """'025' / ' 8500' / '' -> float or None (0 counts as missing)."""
    try:
        return float(str(text).strip()) or None
    except ValueError:
        return None


def year(yy, cutoff):
    """2-digit year: 00-cutoff = 2000s, later = 1900s ('86' -> 1986, '03' -> 2003)."""
    yy = str(yy or "").strip()
    return (2000 if int(yy) <= cutoff else 1900) + int(yy) if yy.isdigit() and len(yy) == 2 else None


def run(county):
    fips, cutoff = county.county_fips, (county.year - 1) % 100    # effective year on the 2026 roll: 00-25 = 2000s
    deed_cutoff = county.year % 100    # deeds run up to the roll year: 00-26 = 2000s
    roll = {}
    for apn, body in sqlite3.connect(county.raw_dir / "raw.db").execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        v = json.loads(zlib.decompress(body))
        if v.get("Assessment_year") == str(county.year):
            roll[apn] = v
    path = (county.inventory_dir / "arcgis_parcels.parquet").as_posix()
    con = duckdb.connect()
    arcgis = {r[0]: r for r in con.sql(f"""
        SELECT p.apn, p.address, p.lat, p.lon, a.asr_land, a.asr_impr, a.asr_total, a.ownerocc = 'Y',
               a.usable_sq_feet, a.acreage, a.nucleus_use_cd, a.nucleus_zone_cd, a.tranum,
               a.year_effective, a.total_lvg_area, a.bedrooms, a.baths, a.unitqty, a.qual_class_shape, a.garage_stalls,
               a.pool, a.docdate, a.docnmbr, a.doctype
        FROM '{(county.inventory_dir / "parcels.parquet").as_posix()}' p
        LEFT JOIN (FROM read_parquet('{path}', hive_partitioning=false)
                   QUALIFY row_number() OVER (PARTITION BY apn ORDER BY asr_total DESC NULLS LAST) = 1) a USING (apn)
        """).fetchall()}

    out = {"parcels": [], "assessments_final": [], "characteristics": [], "sales": []}
    for apn, (_, address, lat, lon, land, impr, total, owner_occupied, usable, acres, use, zone, tra,
              eff, living, beds, baths, units, quality, garage, pool, docdate, docnmbr, doctype) in arcgis.items():
        out["parcels"].append({"apn": apn, "county_fips": fips, "address": address, "lat": lat, "lon": lon,
                               "lot_sqft": number(usable) or (round(acres * 43560) if acres else None),
                               "land_use_code": (use or "").strip() or None, "zoning": (zone or "").strip() or None,
                               "tax_rate_area": (tra or "").strip() or None})
        out["assessments_final"].append(assessment(apn, fips, roll.get(apn), land, impr, total, owner_occupied))
        living = number(living)
        if living or number(beds) or number(units):
            out["characteristics"].append({
                "apn": apn, "county_fips": fips, "building_number": 1,
                "effective_year": year(eff, cutoff) if (str(eff or "").strip() != "00" or living) else None,
                "living_sqft": living, "bedrooms": number(beds),
                "bathrooms": number(baths) / 10 if number(baths) else None,    # '025' = 2.5
                "units": int(units) if units else None, "grade": (quality or "").strip() or None,
                "garage_spaces": number(garage), "pool": {"Y": True, "N": False}.get((pool or "").strip())})
        d = str(docdate or "").strip()    # MMDDYY
        if d.isdigit() and len(d) == 6 and d != "000000" and year(d[4:], deed_cutoff):
            try:
                day = date(year(d[4:], deed_cutoff), int(d[:2]), int(d[2:4]))
            except ValueError:
                day = None
            out["sales"].append({"apn": apn, "county_fips": fips, "sale_date": day,
                                 "document_number": (docnmbr or "").strip() or None,
                                 "deed_type": (doctype or "").strip() or None})    # last deed only, no price
    for name, s in (("parcels", schema.PARCELS), ("assessments_final", schema.ASSESSMENTS),
                    ("characteristics", schema.CHARACTERISTICS), ("sales", schema.SALES)):
        schema.write(pa.Table.from_pylist(out[name], s), s, county.curated(name))
    print(f"  {len(roll):,} from the roll search, {len(arcgis) - len(roll):,} ArcGIS values only")


def assessment(apn, fips, v, land, improvement, total, owner_occupied):
    out = {"apn": apn, "county_fips": fips}
    if v is None:    # not scraped or no roll search data: ArcGIS values, no exemptions
        return out | {"land_assessed_value": land, "improvement_assessed_value": improvement, "total_assessed_value": total}
    exemptions = v["Total_exemptions_value"] or 0
    homeowner = exemptions if owner_occupied and exemptions <= HOMEOWNER_MAX else 0    # one total; owner-occupied up to 7,000 = homeowners
    return out | {"land_assessed_value": v["Land_Value"], "improvement_assessed_value": v["Improvements_Value"],
                  "other_assessed_value": (v["Fixtures_value"] or 0) + (v["Personal_property_value"] or 0),
                  "total_assessed_value": v["Total_assessed_value"], "homeowner_exemption": homeowner,
                  "other_exemption": exemptions - homeowner, "total_taxable_value": v["Net_taxable_value"]}
