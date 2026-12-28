"""Placer raw.db (bill + Assessor page) + parcels -> curated parcels, assessments_final, characteristics, sales."""

import html
import json
import re
import sqlite3
import zlib
from datetime import date

import duckdb
import pyarrow as pa

from parcelroll import schema

FIELDS = ["ASMT", "FiscalYearFrom", "BilMarketLandValue", "BilFixedImprValue", "BilGrowingImprValue",
          "BilStructuralImprValue", "BilPersonalPropValue", "BilPersonalPropMHValue", "ValueDescExempt1",
          "BilledExemptionAmt1", "ValueDescExempt2", "BilledExemptionAmt2", "NETVALUE", "TOTALTAX"]
SPAN = re.compile(r'id="(' + "|".join(FIELDS) + r')"[^>]*>([^<]*)<')
TABLE = re.compile(r"<caption[^>]*>([^<]*)</caption>(.*?)</table>", re.S)
ROW = re.compile(r"<td[^>]*>([^<]*)</td>\s*<td[^>]*>([^<]*)</td>")


def number(text):
    """'$1,519.77' / '-7000' / '' -> float or None"""
    text = (text or "").replace("$", "").replace(",", "").strip()
    try:
        return float(text)
    except ValueError:
        return None


def tables(page):
    """Assessor page -> [(caption, {label: value})] in page order."""
    clean = lambda s: " ".join(html.unescape(s).split())    # labels have double spaces ("Number of  units")
    return [(clean(cap), {clean(k): clean(v) for k, v in ROW.findall(body)})
            for cap, body in TABLE.findall(page or "")]


def read_raw(county):
    """raw.db -> {apn: (bill fields or None, page tables)}; old rows hold only the bill HTML."""
    out = {}
    db = sqlite3.connect(county.raw_dir / "raw.db")
    for apn, status, body in db.execute("SELECT apn, status, body FROM raw WHERE status IN ('ok', 'no_bill')"):
        text = zlib.decompress(body).decode() if body else ""
        j = json.loads(text) if text.startswith("{") else {"bill": text or None, "page": None}
        bill = dict(SPAN.findall(j["bill"])) if j["bill"] else None
        if bill and (bill.get("ASMT", "").replace("-", "") != apn
                     or bill.get("FiscalYearFrom", str(county.year)) != str(county.year)):    # another parcel / year
            bill = None
        out[apn] = (bill, tables(j["page"]))
    return out


def assessment(apn, fips, v, arcgis):
    out = {"apn": apn, "county_fips": fips}
    if v is None:    # non-taxable or no bill: ArcGIS values, no exemptions or tax
        if arcgis is None:
            return out
        land, improvement = arcgis
        return out | {"land_assessed_value": land, "improvement_assessed_value": improvement,
                      "total_assessed_value": (land or 0) + (improvement or 0)}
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
    return out | {"land_assessed_value": land, "improvement_assessed_value": improvement, "other_assessed_value": other,
                  "total_assessed_value": land + improvement + other, "homeowner_exemption": homeowner,
                  "other_exemption": other_exemption, "total_taxable_value": number(v.get("NETVALUE")),
                  "total_tax": number(v.get("TOTALTAX"))}


def buildings(apn, fips, page):
    rows = []
    for cap, b in page:
        if cap != "Building Description":
            continue
        home = "RESID" in b.get("Building Type", "").upper()
        sqft = number(b.get("Building Square Footage")) or None
        full, half = number(b.get("Full Baths")), number(b.get("Half Baths"))
        whole = lambda k: int(number(b.get(k))) if number(b.get(k)) else None
        rows.append({"apn": apn, "county_fips": fips, "building_number": whole("Building Seq. Number"),
                     "building_type": b.get("Building Type") or None, "year_built": whole("Year Built"),
                     "living_sqft": sqft if home else None, "building_sqft": None if home else sqft,
                     "bedrooms": number(b.get("Bedrooms")) if home else None,
                     "bathrooms": (full or 0) + 0.5 * (half or 0) if home and (full or half) else None,
                     "units": whole("Number of units"), "garage_sqft": number(b.get("Garage Size")) or None,
                     "fireplaces": int(number(b.get("FirePlaces")) or 0) if b.get("FirePlaces") else None,
                     "pool": b.get("Pools", "").upper() not in ("", "0", "N", "NO") if "Pools" in b else None})
    return rows


def run(county):
    fips = county.county_fips
    con = duckdb.connect()
    parcels = con.sql(f"SELECT apn, address, lat, lon FROM '{(county.inventory_dir / 'parcels.parquet').as_posix()}'").fetchall()
    path = (county.inventory_dir / "public_parcels.parquet").as_posix()    # ArcGIS has no roll year; matches the 2026 bills
    arcgis = {a: (land, structure) for a, land, structure in con.sql(
        f"SELECT Asmt, any_value(LandValue), any_value(Structure) FROM '{path}' GROUP BY Asmt").fetchall()}
    raw = read_raw(county)
    out = {"parcels": [], "assessments_final": [], "characteristics": [], "sales": []}
    for apn, address, lat, lon in parcels:
        bill, page = raw.get(apn, (None, []))
        info = next((t for cap, t in page if cap == "Property Information"), {})
        out["parcels"].append({"apn": apn, "county_fips": fips, "address": address, "lat": lat, "lon": lon,
                               "lot_sqft": number(info.get("Lot Size(SqFt)")) or None,
                               "land_use": info.get("Property Type") or None, "tax_rate_area": info.get("Tax Rate Area(TRA)") or None})
        out["assessments_final"].append(assessment(apn, fips, bill, arcgis.get(apn)))
        out["characteristics"] += buildings(apn, fips, page)
        doc, day = info.get("Current Document Number"), info.get("Current Document Date")    # M/D/YYYY
        if doc or day:
            m, d, y = (day.split("/") + ["", "", ""])[:3] if day else ("", "", "")
            out["sales"].append({"apn": apn, "county_fips": fips, "document_number": doc or None,
                                 "sale_date": date(int(y), int(m), int(d)) if y.isdigit() and m.isdigit() and d.isdigit() else None})
    for name, s in (("parcels", schema.PARCELS), ("assessments_final", schema.ASSESSMENTS),
                    ("characteristics", schema.CHARACTERISTICS), ("sales", schema.SALES)):
        schema.write(pa.Table.from_pylist(out[name], s), s, county.curated(name))
    with_bill = sum(1 for b, _ in raw.values() if b)
    with_page = sum(1 for _, p in raw.values() if p)
    print(f"  {len(parcels):,} parcels: {with_bill:,} with a 2026 bill, {with_page:,} with an Assessor page")
