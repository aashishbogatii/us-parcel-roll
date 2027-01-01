"""Riverside assessor ValueHistory JSON per parcel (roll year only) -> raw.db."""

import json

import duckdb

from parcelroll.scrape import BLOCKED, browser_session, scrape_parcels
from parcelroll.yearcheck import spread

HEADERS = {"Accept": "application/json", "ModuleId": "409", "TabId": "65"}


def roll_year(j, year):
    """Keep only the roll year's records and their value columns."""
    records = [r for r in j["records"] if r["taxyear"] == year]
    ids = {str(r["asmtid"]) for r in records}
    return {"records": records, "detail": [{k: v for k, v in d.items() if not k.isdigit() or k in ids} for d in j["detail"]]}


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        r = s.get(url, params={"pin": apn, "year": 10}, headers=HEADERS, timeout=60)
        if r.status_code in BLOCKED:    # AWS load balancer rate limit
            return "blocked", f"HTTP {r.status_code}"
        if r.status_code == 500 and not r.text.strip():
            return "no_data", None    # PIN has no assessment (common areas, roads)
        if r.status_code != 200:
            return "error", f"HTTP {r.status_code}: {r.text[:300]}"
        values = roll_year(r.json(), county.year)
        return ("ok", json.dumps(values)) if values["records"] else ("no_data", None)

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """All APNs from parcels.parquet (parcels + condos)."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]


def source_years(county):
    """Tax years in the value history of three parcels (pre-scrape year check)."""
    s, years = browser_session(), set()
    for apn in spread(parcel_list(county)):
        r = s.get(county.get("roll_url"), params={"pin": apn, "year": 10}, headers=HEADERS, timeout=60)
        if r.status_code == 200:
            years |= {int(rec["taxyear"]) for rec in r.json()["records"]}
    return years
