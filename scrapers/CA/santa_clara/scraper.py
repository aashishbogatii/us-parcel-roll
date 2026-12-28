"""Santa Clara TellerOnline bill search per APN -> raw.db (current-year bill items as JSON)."""

import json
import uuid

import duckdb

from parcelroll.scrape import BLOCKED, browser_session, scrape_parcels


def refresh_token(s, url):
    """Get an XSRF token for the session (anonymous TellerOnline)."""
    r = s.get(f"{url}/xsrf-token", headers={"Tid": str(uuid.uuid4()), "Accept": "text/plain"}, timeout=60)
    r.raise_for_status()
    s.headers["X-XSRF-TOKEN"] = r.text.strip().strip('"')


def run(county, limit=None):
    url = county.get("roll_url")
    tax_year = f"{county.year}/{county.year + 1}"

    def new_session():
        s = browser_session()
        s.headers.update({"Btid": str(uuid.uuid4()), "ngsw-bypass": "true"})
        refresh_token(s, url)
        return s

    def fetch(s, apn):
        for attempt in range(2):
            r = s.get(f"{url}/search", params={"PageId": 1, "SearchValues[APN]": apn},
                      headers={"Tid": str(uuid.uuid4()), "Accept": "application/json"}, timeout=60)
            if r.status_code not in (400, 401) or attempt:
                break
            refresh_token(s, url)    # expired token
        if r.status_code in BLOCKED:    # 403 = CloudFront country block (VPN off)
            return "blocked", f"HTTP {r.status_code}"
        if r.status_code != 200:
            return "error", f"HTTP {r.status_code}: {r.text[:300]}"
        items = r.json() or []
        dashed = f"{apn[:3]}-{apn[3:5]}-{apn[5:]}"
        if any(dashed not in i["title"] for i in items):
            return "error", "got another APN's bills"
        bills = [{"title": i["title"], "details": i["details"]} for i in items if tax_year in i["title"]]
        if not bills:
            return "no_bill", json.dumps([i["title"] for i in items])    # other years only, or nothing
        return "ok", json.dumps(bills)

    scrape_parcels(county, parcel_list(county), fetch, new_session=new_session, limit=limit)


def parcel_list(county):
    """APNs from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]
