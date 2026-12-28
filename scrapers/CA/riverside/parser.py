"""Riverside raw.db (ValueHistory JSON) + parcels.parquet -> curated assessment.parquet."""

import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA


def run(county):
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    db = sqlite3.connect(county.raw_dir / "raw.db")
    values = {apn: v for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'")
              if (v := annual_values(json.loads(zlib.decompress(body)), county.year))}
    rows = [row(p, values.get(p["apn"]), county) for p in parcels]
    pq.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA), county.curated_file)
    print(f"  {len(rows):,} parcels ({len(values):,} with values) -> {county.curated_file}")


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


def row(parcel, v, county):
    out = {"apn": parcel["apn"], "county_fips": county.county_fips, "address": parcel["address"],
           "lat": parcel["lat"], "lon": parcel["lon"]}
    if v is None:    # no assessment for the roll year
        return out
    return out | {
        "land_assessed_value": v["land"],
        "improvement_assessed_value": v["impr"],
        "other_assessed_value": v["other"],
        "total_assessed_value": v["land"] + v["impr"] + v["other"],
        "homeowner_exemption": v["hox"],
        "other_exemption": v["oex"],
        "total_taxable_value": v["net"],
    }
