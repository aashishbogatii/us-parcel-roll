"""OC assessor query.php JSON per parcel -> raw.db."""

import duckdb
import requests

from parcelroll.scrape import UA, BLOCKED, scrape_parcels
from parcelroll.yearcheck import spread


def new_session():
    s = requests.Session()
    s.headers["User-Agent"] = UA
    return s


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        r = s.get(url, params={"apn": apn}, timeout=45)
        if r.status_code in BLOCKED:
            return "blocked", f"HTTP {r.status_code}"
        body = r.json()
        if not body.get("error"):
            return "ok", r.text
        if "No data found" in (body.get("errorMessage") or ""):
            return "no_data", r.text
        return "error", r.text

    scrape_parcels(county, parcel_list(county), fetch, new_session=new_session, limit=limit)


def parcel_list(county):
    """APNs from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]


def source_years(county):
    """Year of the assessed value lookup for three parcels (pre-scrape year check)."""
    s, years = new_session(), set()
    for apn in spread(parcel_list(county)):
        body = s.get(county.get("roll_url"), params={"apn": apn}, timeout=45).json()
        if str(body.get("year", "")).isdigit():
            years.add(int(body["year"]))
    return years
