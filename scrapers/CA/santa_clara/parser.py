"""Santa Clara raw.db (TellerOnline bill items) + parcels.parquet -> curated assessment.parquet."""

import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA

DETAIL = "_heading2__popup_View Bill Detail"
NET = "Total Land, Improvements, Personal Property (Details Below)"


def run(county):
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    db = sqlite3.connect(county.raw_dir / "raw.db")
    bills = {apn: v for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'")
             if (v := bill_values(json.loads(zlib.decompress(body)))) is not None}
    rows = [row(p, bills.get(p["apn"]), county) for p in parcels]
    pq.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA), county.curated_file)
    print(f"  {len(rows):,} parcels ({len(bills):,} with a bill) -> {county.curated_file}")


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


def row(parcel, v, county):
    out = {"apn": parcel["apn"], "county_fips": county.county_fips, "address": parcel["address"],
           "lat": parcel["lat"], "lon": parcel["lon"]}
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
