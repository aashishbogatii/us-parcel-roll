"""Placer raw.db (Assessor print view) + parcels -> curated parcels, assessments_final, characteristics, sales."""

import html
import json
import re
import sqlite3
import zlib
from datetime import date

import duckdb
import pyarrow as pa

from parcelroll import schema

TABLE = re.compile(r"<caption[^>]*>([^<]*)</caption>(.*?)(?=<caption|$)", re.S)    # Property Information has no </table>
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
    """raw.db -> {apn: print view tables}; old rows ({"bill", "page"} JSON) use their page."""
    out = {}
    for apn, body in sqlite3.connect(county.raw_dir / "raw.db").execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        text = zlib.decompress(body).decode() if body else ""
        out[apn] = tables(json.loads(text)["page"] if text.startswith("{") else text)
    return out


def assessment(apn, fips, page, arcgis):
    """Roll values from the print view (current roll; no year on the page); ArcGIS values if no page."""
    out = {"apn": apn, "county_fips": fips}
    v = next((t for cap, t in page if cap == "Roll Values"), None)
    if v is None:    # not scraped (non-taxable): ArcGIS values, no exemptions
        if arcgis is None:
            return out
        land, improvement = arcgis
        return out | {"land_assessed_value": land, "improvement_assessed_value": improvement,
                      "total_assessed_value": (land or 0) + (improvement or 0)}
    value = lambda k: number(v.get(k)) or 0.0
    land = value("Land")
    improvement = value("Structural Imprv") + value("Growing Imprv.")
    other = value("Fixtures Real Property") + value("Fixtures Personal Property") + value("Personal Property") + value("Manufactured Homes")
    return out | {"land_assessed_value": land, "improvement_assessed_value": improvement, "other_assessed_value": other,
                  "total_assessed_value": land + improvement + other, "homeowner_exemption": value("Homeowners Exemption(HOX)"),
                  "other_exemption": value("Other Exemptions"), "total_taxable_value": number(v.get("Net Assessed Value"))}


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
    path = (county.inventory_dir / "public_parcels.parquet").as_posix()    # ArcGIS has no roll year; fallback for unscraped parcels
    arcgis = {a: (land, structure) for a, land, structure in con.sql(
        f"SELECT Asmt, any_value(LandValue), any_value(Structure) FROM '{path}' GROUP BY Asmt").fetchall()}
    raw = read_raw(county)
    out = {"parcels": [], "assessments_final": [], "characteristics": [], "sales": []}
    for apn, address, lat, lon in parcels:
        page = raw.get(apn, [])
        info = next((t for cap, t in page if cap == "Property Information"), {})
        out["parcels"].append({"apn": apn, "county_fips": fips, "address": address, "lat": lat, "lon": lon,
                               "lot_sqft": number(info.get("Lot Size(SqFt)")) or None,
                               "land_use": info.get("Property Type") or None, "tax_rate_area": info.get("Tax Rate Area(TRA)") or None})
        out["assessments_final"].append(assessment(apn, fips, page, arcgis.get(apn)))
        out["characteristics"] += buildings(apn, fips, page)
        doc, day = info.get("Current Document Number"), info.get("Current Document Date")    # M/D/YYYY
        if doc or day:
            m, d, y = (day.split("/") + ["", "", ""])[:3] if day else ("", "", "")
            out["sales"].append({"apn": apn, "county_fips": fips, "document_number": doc or None,
                                 "sale_date": date(int(y), int(m), int(d)) if y.isdigit() and m.isdigit() and d.isdigit() else None})
    for name, s in (("parcels", schema.PARCELS), ("assessments_final", schema.ASSESSMENTS),
                    ("characteristics", schema.CHARACTERISTICS), ("sales", schema.SALES)):
        schema.write(pa.Table.from_pylist(out[name], s), s, county.curated(name))
    print(f"  {len(parcels):,} parcels, {len(raw):,} with an Assessor page")
