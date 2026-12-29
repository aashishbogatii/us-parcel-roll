"""Santa Clara raw.db (TellerOnline bill items) + parcels -> curated parcels, assessments_final."""

import json
import sqlite3
import zlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema

DETAIL = "_heading2__popup_View Bill Detail"
NET = "Total Land, Improvements, Personal Property (Details Below)"


def run(county):
    fips = county.county_fips
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    tra = dict(duckdb.sql(f"""SELECT APN, any_value(TAX_RATE_AREA) FROM read_parquet(
        '{(county.inventory_dir / "arcgis_parcels.parquet").as_posix()}', hive_partitioning = false) GROUP BY APN""").fetchall())
    db = sqlite3.connect(county.raw_dir / "raw.db")
    bills = {apn: v for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'")
             if (v := bill_values(json.loads(zlib.decompress(body)))) is not None}
    schema.write(pa.Table.from_pylist([
        {"apn": p["apn"], "county_fips": fips, "address": p["address"], "lat": p["lat"], "lon": p["lon"],
         "tax_rate_area": str(tra[p["apn"]]) if tra.get(p["apn"]) else None} for p in parcels],
        schema.PARCELS), schema.PARCELS, county.curated("parcels"))
    schema.write(pa.Table.from_pylist([row(p["apn"], bills.get(p["apn"]), fips) for p in parcels], schema.ASSESSMENTS),
                 schema.ASSESSMENTS, county.curated("assessments_final"))
    print(f"  {len(parcels):,} parcels, {len(bills):,} with a 2026 bill")


def money(text):
    """'$1,234.00' / '($0.01)' / '' -> float or None"""
    text = (text or "").replace("$", "").replace(",", "").strip()
    if not text:
        return None
    return -float(text[1:-1]) if text.startswith("(") else float(text)


def bill_values(items):
    """Bill detail rows of the first item that has them: {'Land': (value, tax), ...}, or None."""
    details = next((d for d in ({x["description"]: x["value"] for x in i["details"]} for i in items) if DETAIL in d), None)
    if details is None:    # no item with a bill detail popup
        return None
    popup = json.loads(json.loads(details[DETAIL])["popupData"])
    table = next(t for t in popup["popupDataTables"] if t["header"] is None)
    return {r[0]: (money(r[1]), money(r[3])) for r in table["rows"]}


def row(apn, v, fips):
    out = {"apn": apn, "county_fips": fips}
    if v is None:    # no current bill
        return out
    value = lambda name: v.get(name, (None, None))[0] or 0.0
    land, improvement, other = value("Land"), value("Improvements"), value("Personal Property")
    return out | {
        "land_assessed_value": land,
        "improvement_assessed_value": improvement,
        "other_assessed_value": other,
        "total_assessed_value": land + improvement + other,
        "homeowner_exemption": value("Less Home Owner's Exemption"),
        "other_exemption": value("Other Exemption"),
        "total_taxable_value": v.get(NET, (None, None))[0],
        "total_tax": v.get("Total Taxes", (None, None))[1],
    }
