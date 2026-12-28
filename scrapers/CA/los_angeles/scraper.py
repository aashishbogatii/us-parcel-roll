"""LA Assessor portal per AIN: parceldetail + parcel_ownershiphistory -> raw.db."""

import json

import duckdb

from parcelroll.scrape import BLOCKED, scrape_parcels

PARTS = {"detail": "parceldetail", "ownership": "parcel_ownershiphistory"}


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, ain):
        body = {}
        for part, path in PARTS.items():
            r = s.get(f"{url}/{path}", params={"ain": ain}, timeout=60)
            if r.status_code in BLOCKED:
                return "blocked", f"HTTP {r.status_code}"
            if part == "detail" and r.status_code == 404:
                return "no_data", None
            if r.status_code != 200 or not r.text.startswith("{"):
                return "error", f"HTTP {r.status_code}: {r.text[:300]}"
            body[part] = r.json()
        return "ok", json.dumps(body)

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    path = (county.raw_dir / "raw.parquet").as_posix()
    return [r[0] for r in duckdb.execute(
        f"SELECT DISTINCT AIN FROM read_parquet('{path}', hive_partitioning = false) "
        f"WHERE Roll_Year = '{county.year}' AND AIN IS NOT NULL ORDER BY AIN").fetchall()]
