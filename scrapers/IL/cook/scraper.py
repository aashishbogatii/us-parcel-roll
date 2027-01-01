"""Cook Assessor property details -> raw.db: market values of incentive-class parcels (4, 6, 7, 8, 9)."""

import json

import duckdb
import requests

from parcelroll.scrape import BLOCKED, browser_session, scrape_parcels

# summary: total market and assessed values per stage; current: land / building / total market value, latest stage
PAGES = {"summary": "value_summary_cc", "current": "curyear_asmt_values"}


def tables(html):
    """The value tables: from the first datalet to the Actions panel."""
    start = html.find('<div class="holder">')
    return html[start:html.find("Actions", start)] if start >= 0 else html


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, pin):
        body = {}
        for part, mode in PAGES.items():
            r = s.get(url, params={"UseSearch": "no", "pin": pin, "mode": mode}, timeout=60)
            if r.status_code in BLOCKED:
                return "blocked", f"HTTP {r.status_code}"
            if "Parcel #" not in r.text:
                return "error", f"HTTP {r.status_code}: not a parcel page {r.url}"
            body[part] = tables(r.text)
        if "CCAO" not in body["summary"] and "BORVALUE" not in body["summary"]:
            return "no_data", json.dumps(body)
        return "ok", json.dumps(body)

    pins = parcel_list(county)
    try:
        status, body = fetch(browser_session(), pins[0])
    except Exception as e:
        status, body = "error", str(e)
    if status not in ("ok", "no_data"):
        print(f"  WARNING: property details site not usable ({body[:200]}); incentive classes keep the market values "
              f"already in raw.db (if any). Run scrape again later.")
        return
    scrape_parcels(county, pins, fetch, limit=limit)


def parcel_list(county):
    """PINs whose class starts with an incentive class digit, from the downloaded assessed values."""
    path = (county.raw_dir / "assessed_values.parquet").as_posix()
    digits = ", ".join(f"'{d}'" for d in county.get("incentive_classes"))
    return [r[0] for r in duckdb.execute(
        f"SELECT DISTINCT pin FROM read_parquet('{path}', hive_partitioning = false) WHERE left(class, 1) IN ({digits}) ORDER BY pin").fetchall()]


def source_years(county):
    """Years in the Assessor's assessed values dataset (pre-scrape year check)."""
    url = f"{county.get('open_data')}/resource/{county.get('datasets.assessed_values.id')}.json"
    rows = requests.get(url, params={"$select": "year", "$group": "year"}, timeout=120).json()
    return {int(r["year"]) for r in rows if str(r.get("year", "")).isdigit()}
