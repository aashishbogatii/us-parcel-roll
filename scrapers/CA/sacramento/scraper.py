"""Sacramento assessor API per parcel: values, characteristics, parcel info, zoning -> raw.db (plain requests)."""

import json

import duckdb
import requests

from parcelroll.scrape import BLOCKED, scrape_parcels
from parcelroll.yearcheck import spread

PARTS = {"values": "{apn}/assessmentvaluescurrentyear", "chars": "{apn}/buildingcharacteristics",
         "parcel": "public/{apn}", "zones": "{apn}/zones"}


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        body = {}
        for part, path in PARTS.items():
            try:
                r = s.get(f"{url}/{path.format(apn=apn)}", timeout=45)
            except requests.ConnectionError as e:    # the firewall also blocks by dropping connections
                return "blocked", str(e)[:200]
            if r.status_code in BLOCKED or "Request Rejected" in r.text[:200]:    # firewall page
                return "blocked", r.text[:200]
            if r.status_code != 200:
                return "error", f"{part}: HTTP {r.status_code}: {r.text[:200]}"
            body[part] = r.json()
        return ("ok" if body["values"].get("ParcelNumber") else "no_data"), json.dumps(body)

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.sql(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]


def source_years(county):
    """RollYear of the current-year values for three parcels (pre-scrape year check)."""
    years = set()
    for apn in spread(parcel_list(county)):
        j = requests.get(f"{county.get('roll_url')}/{apn}/assessmentvaluescurrentyear", timeout=45).json()
        if str(j.get("RollYear", "")).isdigit():
            years.add(int(j["RollYear"]))
    return years
