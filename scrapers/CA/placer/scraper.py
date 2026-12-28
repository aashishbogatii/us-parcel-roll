"""Placer HTML tax bill (Megabyte TaxBillv2) per taxable parcel -> raw.db."""

import re

import duckdb

from parcelroll.scrape import BLOCKED, scrape_parcels


def bill_part(html):
    """The bill section, fiscal year through total taxes (drops payment stubs and viewstate)."""
    start = html.rfind("<", 0, html.find('id="FiscalYearFrom"'))
    end = html.find("</span>", html.find('id="TOTALTAX"')) + len("</span>")
    return html[start:end]


def run(county, limit=None):
    url = county.get("roll_url")

    def fetch(s, apn):
        params = {"County": "placer", "Asmt": apn, "TaxYear": county.year, "RollCat": "CS", "RollYr": "",
                  "RollType": "S", "DisplayType": "HTML"}
        r = s.get(url, params=params, timeout=60)
        if r.status_code in BLOCKED:
            return "blocked", f"HTTP {r.status_code}"
        if 'id="TOTALTAX"' in r.text:
            asmt = re.search(r'id="ASMT"[^>]*>([^<]*)<', r.text)
            if not asmt or asmt.group(1).replace("-", "") != apn:    # server mixes up parallel requests under load
                return "error", f"got the bill of {asmt.group(1) if asmt else '?'}"
            return "ok", bill_part(r.text)
        if "<title>" in r.text and "Error Page" in r.text:
            return "no_bill", None
        return "error", f"HTTP {r.status_code}: {r.text[:500]}"

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """Taxable assessment numbers from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' WHERE taxable ORDER BY apn").fetchall()]
