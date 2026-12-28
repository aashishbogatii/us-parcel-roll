"""<County> raw.db -> curated assessment.parquet."""

import sqlite3
import zlib

from bs4 import BeautifulSoup

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA


def money(text):
    return float(text.replace("$", "").replace(",", "")) if text else None


def run(county):
    db = sqlite3.connect(county.raw_dir / "raw.db")
    rows = []
    for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        soup = BeautifulSoup(zlib.decompress(body), "html.parser")
        page = {th.get_text(strip=True): td.get_text(strip=True)
                for th, td in (tr.select("th, td")[:2] for tr in soup.select("table.values tr"))}
        land, improvement = money(page.get("Land")), money(page.get("Improvements"))
        rows.append({
            "apn": apn,
            "county_fips": county.county_fips,
            "land_assessed_value": land,
            "improvement_assessed_value": improvement,
            "total_assessed_value": (land or 0) + (improvement or 0),
            "homeowner_exemption": money(page.get("Homeowners Exemption")),
            "total_tax": money(page.get("Total Tax")),
        })
    pq.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA), county.curated_file)
