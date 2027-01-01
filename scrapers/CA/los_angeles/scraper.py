"""LA Assessor portal per AIN: parceldetail + parcel_ownershiphistory -> raw.db."""

import json

import duckdb
import requests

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


def source_years(county):
    """Roll years in the Assessor's ArcGIS parcel layer, the source of the values (pre-scrape year check)."""
    r = requests.get(f"{county.get('parcels.source_url')}/query", timeout=180, params={
        "where": "1=1", "returnGeometry": "false", "f": "json", "groupByFieldsForStatistics": "Roll_Year",
        "outStatistics": json.dumps([{"statisticType": "count", "onStatisticField": "AIN", "outStatisticFieldName": "n"}])})
    return {int(f["attributes"]["Roll_Year"]) for f in r.json()["features"] if str(f["attributes"]["Roll_Year"]).isdigit()}
