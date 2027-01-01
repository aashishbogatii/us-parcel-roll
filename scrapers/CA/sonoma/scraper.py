"""Sonoma CRA ArcGIS layer -> raw.parquet (same downloader as Alameda)."""

import json

import requests

from scrapers.CA.alameda.scraper import run  # noqa: F401


def source_years(county):
    """Value601RollYear values in the CRA layer (pre-scrape year check)."""
    r = requests.get(f"{county.get('roll_url')}/query", timeout=180, params={
        "where": "1=1", "returnGeometry": "false", "f": "json", "groupByFieldsForStatistics": "Value601RollYear",
        "outStatistics": json.dumps([{"statisticType": "count", "onStatisticField": "Asmt", "outStatisticFieldName": "n"}])})
    return {int(f["attributes"]["Value601RollYear"]) for f in r.json()["features"] if f["attributes"]["Value601RollYear"]}
