"""Fresno parcel layer (Assessor roll values) -> raw.parquet; Assessor value lookup for the roll-year check."""

import re
import time
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from parcelroll.scrape import UA

S, I, F = pa.string(), pa.int64(), pa.float64()
# Owner names and mailing addresses (NAME1, NAME2, ADDRESS1-4) are never requested.
FIELDS = pa.schema([
    ("OBJECTID", I), ("APN", S), ("SOURCE_LAYER", S), ("ASSESS_LAND_VAL", I), ("ASSESS_IMP_VAL", I), ("PERS_PROP_VAL", I),
    ("HOMEOWNER_EXEMP", I), ("TOTAL_ASSESSED_VALUE", I), ("LOT_AREA", F), ("TAX_AREA_CODE", S), ("USE_PRIMARY", S),
    ("USE_SECONDARY", S), ("USE_HIGH_BEST", S), ("RECORDING_DATE", I), ("INSTRUMENT_NUMBER", S), ("CONTRACT_TYPE", S),
    ("CONTRACT_NUMBER", S), ("ADDRESS_STATUS", S), ("SITEADDRESS1", S), ("SITEADDRESS2", S), ("LATITUDE", F), ("LONGITUDE", F)])


def get(s, url, **params):
    for attempt in range(5):
        try:
            body = s.get(url, params={**params, "f": "json"}, timeout=180).json()
            if "error" not in body:
                return body
            err = body["error"]
        except Exception as e:
            err = e
        if attempt == 4:
            raise RuntimeError(f"{url}: {err}")
        time.sleep(2 ** attempt)


def run(county, limit=None):
    url = county.get("roll_url")
    s = requests.Session()
    s.headers["User-Agent"] = UA
    page = get(s, url)["maxRecordCount"]
    total = get(s, f"{url}/query", where="1=1", returnCountOnly="true")["count"]
    offsets = list(range(0, min(total, limit or total), page))
    print(f"  {total:,} rows, {len(offsets):,} pages of {page}", flush=True)

    def fetch(offset):
        body = get(s, f"{url}/query", where="1=1", outFields=",".join(FIELDS.names), orderByFields="OBJECTID",
                   resultOffset=offset, resultRecordCount=page, returnGeometry="false")
        return [f["attributes"] for f in body["features"]]

    rows = []
    with ThreadPoolExecutor(county.get("scrape.concurrency", 4)) as pool:
        for k, part in enumerate(pool.map(fetch, offsets), 1):
            rows += part
            if k % 25 == 0:
                print(f"  {k}/{len(offsets)} pages, {len(rows):,} rows", flush=True)
    if not limit and len(rows) != total:
        raise RuntimeError(f"{len(rows):,} rows fetched, layer reports {total:,}")
    out = county.raw_dir / "raw.parquet"
    pq.write_table(pa.Table.from_pylist(rows, FIELDS), out, compression="zstd")
    print(f"  {len(rows):,} rows -> {out}")


def lookup_values(page):
    """Assessor value lookup HTML -> yearcheck values, or None without a result. Prop 8 parcels list the assessed
    value first, then the Prop 13 value."""
    text = " ".join(re.sub(r"<[^>]+>", " ", page).split())
    year = re.search(r"for the (\d{4})-\d{4} tax year", text)
    if not year:
        return None
    value = lambda label: float((re.search(re.escape(label) + r":\s*([\d,]+)", text) or [None, "0"])[1].replace(",", ""))
    return {"year": int(year[1]), "land_assessed_value": value("Land"), "improvement_assessed_value": value("Imps/TFI"),
            "other_assessed_value": value("Personal Property") + value("Mobile Home"),
            "exemptions": value("Homeowner's Exemption Value")}


def year_values(county, s, apn):
    r = s.get(county.get("year_check.url"), timeout=60,
              params={"SearchType": 0, "Book": apn[:3], "Page": apn[3:6], "BlockParcel": apn[6:]})
    r.raise_for_status()
    return lookup_values(r.text)
