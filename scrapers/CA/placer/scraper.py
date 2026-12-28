"""Placer per taxable parcel: Megabyte tax bill (2026 values, tax) + Assessor page (characteristics) -> raw.db."""

import json
import re

import duckdb

from parcelroll.scrape import BLOCKED, scrape_parcels

PAGE_APN = re.compile(r"Assessor Parcel Number\(APN\)</td>\s*<td[^>]*>([\d-]+)<")


def bill_part(html):
    """The bill section, fiscal year through total taxes (drops payment stubs and viewstate)."""
    start = html.rfind("<", 0, html.find('id="FiscalYearFrom"'))
    end = html.find("</span>", html.find('id="TOTALTAX"')) + len("</span>")
    return html[start:end]


def page_part(html):
    """The Assessor print view's tables: property information, roll values, every building."""
    return html[html.find("<table"):html.rfind("</table>") + len("</table>")]


def run(county, limit=None):
    url, page_url = county.get("roll_url"), county.get("asr_url")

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
            bill = bill_part(r.text)
        elif "<title>" in r.text and "Error Page" in r.text:
            bill = None
        else:
            return "error", f"bill HTTP {r.status_code}: {r.text[:300]}"

        p = s.get(page_url.format(apn=apn), timeout=90)
        if p.status_code in BLOCKED:
            return "blocked", f"HTTP {p.status_code}"
        found = PAGE_APN.search(p.text)
        if p.status_code != 200 or not found:
            return "error", f"page HTTP {p.status_code}: {p.text[:300]}"
        if found.group(1).replace("-", "") != apn:
            return "error", f"got the page of {found.group(1)}"
        return ("ok" if bill else "no_bill"), json.dumps({"bill": bill, "page": page_part(p.text)})

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


def parcel_list(county):
    """Taxable assessment numbers from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' WHERE taxable ORDER BY apn").fetchall()]
