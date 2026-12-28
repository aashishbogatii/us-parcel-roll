"""Placer Assessor print view per taxable parcel (values, characteristics, lot, deed) -> raw.db."""

import re

import duckdb

from parcelroll.scrape import BLOCKED, scrape_parcels

PAGE_APN = re.compile(r"Assessor Parcel Number\(APN\)</td>\s*<td[^>]*>([\d-]+)<")


def page_part(html):
    """The print view's tables: property information, roll values, every building."""
    return html[html.find("<table"):html.rfind("</table>") + len("</table>")]


def run(county, limit=None):
    page_url = county.get("asr_url")

    def fetch(s, apn):
        p = s.get(page_url.format(apn=apn), timeout=90)
        if p.status_code in BLOCKED:
            return "blocked", f"HTTP {p.status_code}"
        found = PAGE_APN.search(p.text)
        if p.status_code != 200 or not found:
            return "error", f"page HTTP {p.status_code}: {p.text[:300]}"
        if found.group(1).replace("-", "") != apn:
            return "error", f"got the page of {found.group(1)}"
        return "ok", page_part(p.text)

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """Taxable assessment numbers from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' WHERE taxable ORDER BY apn").fetchall()]
