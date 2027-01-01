"""Santa Clara Assessor current roll ArcGIS layer -> raw.parquet (same downloader as Alameda)."""

import re

import requests

from scrapers.CA.alameda.scraper import run  # noqa: F401


def source_years(county):
    """Roll year in the Assessor layer's name and description ("RY2026", "Tax RY 2026"); pre-scrape year check."""
    meta = requests.get(county.get("roll_url"), params={"f": "json"}, timeout=60).json()
    return {int(y) for y in re.findall(r"RY ?(20\d\d)", f"{meta.get('name', '')} {meta.get('description', '')}")}
