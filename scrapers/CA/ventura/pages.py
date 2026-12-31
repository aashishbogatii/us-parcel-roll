"""Ventura Assessor property search page per parcel -> raw/<year>/pages.db (values, exemptions, characteristics).
Kept apart from the build (assessments come from the county layer); run with: python run.py --state CA --county ventura
--part pages. The site allows about 20 lookups a minute."""

import re

import duckdb

from parcelroll.scrape import BLOCKED, browser_session, scrape_parcels

NO_RESULT = re.compile(r"no (records?|results?|parcels?|propert(y|ies)) (were )?found|not found|invalid", re.I)


def parcel_list(county):
    path = (county.raw_dir / "raw.parquet").as_posix()
    return [r[0] for r in duckdb.sql(f"""SELECT DISTINCT APN10 FROM read_parquet('{path}')
        WHERE regexp_full_match(APN10, '[0-9]{{10}}') AND APN_SUFFIX IS NOT NULL ORDER BY 1""").fetchall()]


def new_session():
    s = browser_session()
    s.form_token = None
    return s


def token(s, url):
    page = s.get(url, timeout=60).text
    found = re.search(r'name="token"[^>]*value="([^"]+)"', page) or re.search(r'value="([^"]+)"[^>]*name="token"', page)
    return found[1] if found else None


def result_part(page):
    """The result section only (from the value date line to the end of the main content)."""
    start = page.find("Value data is as of")
    end = page.find("</main>", start)
    return page[start:end if end > 0 else None]


def run(county, limit=None):
    url = county.get("year_check.url")

    def fetch(s, apn):
        for attempt in range(2):
            if not s.form_token:
                s.form_token = token(s, url)
            r = s.post(url, timeout=60, data={"apn": apn, "street_nr": "", "street": "", "street_type": "", "token": s.form_token})
            if r.status_code in BLOCKED:
                return "blocked", f"HTTP {r.status_code}"
            if r.status_code != 200:
                return "error", f"HTTP {r.status_code}: {r.text[:300]}"
            if "Land Value" in r.text and "Value data is as of" in r.text:
                return "ok", result_part(r.text)
            text = " ".join(re.sub(r"<[^>]+>", " ", r.text).split())
            if NO_RESULT.search(text):
                return "no_data", text[:2000]
            s.form_token = None    # form shown again: token expired; fetch a new one and retry once
        return "error", f"no result section: {text[:300]}"

    scrape_parcels(county, parcel_list(county), fetch, new_session=new_session, limit=limit, name="pages")
