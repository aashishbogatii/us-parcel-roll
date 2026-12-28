"""Sacramento assessor API JSON per parcel -> raw.db (plain requests: the firewall rejects curl_cffi)."""

import duckdb

from parcelroll.scrape import BLOCKED, scrape_parcels


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        r = s.get(f"{url}/{apn}/assessmentvaluescurrentyear", timeout=45)
        if r.status_code in BLOCKED or "Request Rejected" in r.text[:200]:    # firewall page
            return "blocked", r.text[:200]
        values = r.json()
        return ("ok" if values.get("ParcelNumber") else "no_data"), r.text

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """APNs from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.sql(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]
