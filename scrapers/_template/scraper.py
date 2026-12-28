"""<County> site -> raw.db, one request per parcel."""

import duckdb

from parcelroll.scrape import BLOCKED, scrape_parcels


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        """One parcel -> (status, body): 'ok' / 'no_data' / 'error', or 'blocked' to pause all requests."""
        r = s.get(url, params={"apn": apn}, timeout=60)
        if r.status_code in BLOCKED:
            return "blocked", f"HTTP {r.status_code}"
        if r.status_code != 200:
            return "error", f"HTTP {r.status_code}: {r.text[:300]}"
        return "ok", r.text

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """APNs from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]
