"""San Diego assessor roll search JSON per parcel with a value -> raw.db."""

import json

import duckdb

from parcelroll.scrape import BLOCKED, browser_session, scrape_parcels
from parcelroll.yearcheck import spread


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        r = s.get(url, params={"parcelNumber": apn}, timeout=60)
        if r.status_code in BLOCKED:
            return "blocked", f"HTTP {r.status_code}"
        if r.status_code != 200:
            return "error", f"HTTP {r.status_code}: {r.text[:300]}"
        items = [d for d in r.json() if d.get("Parcel_number") == apn]
        return ("ok", json.dumps(items[0])) if items else ("no_data", None)

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """APNs with an ArcGIS value (the others are 0 in the roll search too)."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' WHERE has_value ORDER BY apn").fetchall()]


def source_years(county):
    """Assessment_year of the roll search for three parcels (pre-scrape year check)."""
    s, years = browser_session(), set()
    for apn in spread(parcel_list(county)):
        r = s.get(county.get("roll_url"), params={"parcelNumber": apn}, timeout=60)
        years |= {int(d["Assessment_year"]) for d in r.json() if str(d.get("Assessment_year", "")).isdigit()}
    return years
