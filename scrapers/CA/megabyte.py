"""Shared Megabyte (MPTS) county code: ArcGIS parcel list, Assessor print view per parcel, curated files."""

import collections
import html
import json
import re
import sqlite3
import time
import zlib
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from parcelroll import schema
from parcelroll.scrape import BLOCKED, scrape_parcels

PRINT_URL = "https://common1.mptsweb.com/mbap/{county}/asr/AsrPrint/{apn}"
PAGE_APN = re.compile(r"Assessor Parcel Number\(APN\)</td>\s*<td[^>]*>([\d-]+)<")
TABLE = re.compile(r"<caption[^>]*>([^<]*)</caption>(.*?)(?=<caption|$)", re.S)    # Property Information has no </table>
ROW = re.compile(r"<td[^>]*>([^<]*)</td>\s*<td[^>]*>([^<]*)</td>")


# --- parcels: ArcGIS layer -> arcgis_parcels.parquet + parcels.parquet

def get(url, **params):
    """GET json, retrying 429/503 and network errors."""
    for attempt in range(5):
        try:
            r = requests.get(url, params=params, timeout=180)
            if r.status_code not in (429, 503):
                return r.json()
        except Exception:
            if attempt == 4:
                raise
        time.sleep(5 * 2 ** attempt)
    raise RuntimeError(f"{url}: still rate limited; run again later")


def download_parcels(county):
    url, folder = county.get("parcels.source_url"), county.inventory_dir
    meta = get(url, f="json")
    page = meta["maxRecordCount"]
    n = get(f"{url}/query", where="1=1", returnCountOnly="true", f="json")["count"]
    print(f"  {n:,} parcels, {-(-n // page):,} pages of {page}")

    def fetch(offset):
        features = get(f"{url}/query", where="1=1", outFields="*", orderByFields=meta.get("objectIdField", "OBJECTID"),
                       resultOffset=offset, resultRecordCount=page, outSR=4326, geometryPrecision=6, f="geojson")["features"]
        return [{**{k: None if v is None else str(v) for k, v in f["properties"].items()},
                 "geometry": json.dumps(f["geometry"]) if f["geometry"] else None} for f in features]

    with ThreadPoolExecutor(county.get("parcels.concurrency", 4)) as pool:
        rows = [r for page_rows in pool.map(fetch, range(0, n, page)) for r in page_rows]
    full = folder / "arcgis_parcels.parquet"
    pq.write_table(pa.Table.from_pylist(rows), full, compression="zstd")
    print(f"  {len(rows):,} rows -> {full}")
    build_parcels(county)


def build_parcels(county):
    """arcgis_parcels.parquet -> parcels.parquet, one row per APN."""
    folder = county.inventory_dir
    full = folder / "arcgis_parcels.parquet"
    fields = county.get("parcels.fields")    # schema column: layer field; only apn is required
    value = lambda name, cast="::VARCHAR": f"nullif(trim(\"{fields[name]}\"), ''){cast}" if name in fields else f"NULL{cast}"
    pick = lambda name, cast="::VARCHAR": f"{value(name, cast)} AS {name}"
    address = (f"regexp_replace(nullif(trim(\"{fields['address']}\"), ''), ' +', ' ', 'g')" if "address" in fields
               else "NULL")
    if "address_if" in fields:    # address only when this field (e.g. the situs street) is filled
        address = f"CASE WHEN nullif(trim(\"{fields['address_if']}\"), '') IS NOT NULL THEN {address} END"
    apn = f"replace(trim(\"{fields['apn']}\"), '-', '')"
    if "apn_suffix" in fields:    # APN stored as 9 digits + a separate 3-digit suffix; blank = 000
        apn += f" || coalesce(nullif(trim(\"{fields['apn_suffix']}\"), ''), '000')"
    code = ", use.code AS land_use_code" if "land_use_code" in fields else ""    # only when the layer has the Assessor use codes
    out = folder / "parcels.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""
        COPY (
            SELECT apn, address, lat, lon, use.name AS land_use{code}, neighborhood, tax_rate_area, land, improvement
            FROM (
                SELECT apn, any_value(address) AS address, any_value(ST_Y(pt)) AS lat, any_value(ST_X(pt)) AS lon,
                       any_value(use) FILTER (WHERE use.code IS NOT NULL OR use.name IS NOT NULL) AS use,
                       any_value(neighborhood) AS neighborhood, any_value(tax_rate_area) AS tax_rate_area,
                       any_value(land) AS land, any_value(improvement) AS improvement
                FROM (
                    SELECT {apn} AS apn, {address} AS address, ST_PointOnSurface(ST_GeomFromGeoJSON(geometry)) AS pt,
                           {{'code': {value('land_use_code')}, 'name': {value('land_use')}}} AS use,
                           {pick('neighborhood')}, {pick('tax_rate_area')}, {pick('land', '::DOUBLE')}, {pick('improvement', '::DOUBLE')}
                    FROM read_parquet('{full.as_posix()}', hive_partitioning = false) WHERE regexp_full_match({apn}, '[0-9A-Za-z]+')
                )
                GROUP BY apn
            )
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    count, with_address = con.execute(f"SELECT count(*), count(address) FROM '{out.as_posix()}'").fetchone()
    print(f"  {count:,} parcels ({with_address:,} with an address) -> {out}")


# --- scrape: Assessor print view per parcel -> raw.db

def page_part(page_html):
    """The print view's tables: property information, roll values, every building."""
    return page_html[page_html.find("<table"):page_html.rfind("</table>") + len("</table>")]


def parcel_list(county):
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    columns = [r[0] for r in duckdb.sql(f"DESCRIBE SELECT * FROM '{path}'").fetchall()]
    taxable = " WHERE taxable" if "taxable" in columns else ""    # Placer: only taxable assessments have a page
    return [r[0] for r in duckdb.sql(f"SELECT apn FROM '{path}'{taxable} ORDER BY apn").fetchall()]


def scrape(county, limit=None):
    name = county.get("megabyte")

    def fetch(s, apn):
        p = s.get(PRINT_URL.format(county=name, apn=apn), timeout=90)
        if p.status_code in BLOCKED:
            return "blocked", f"HTTP {p.status_code}"
        found = PAGE_APN.search(p.text)
        if p.status_code == 404 or (p.status_code == 200 and not found and "<title>Print |" in p.text):
            return "no_data", f"page HTTP {p.status_code}: {p.text[:2000]}"    # no Assessor record for this APN
        if p.status_code != 200 or not found:
            return "error", f"page HTTP {p.status_code}: {p.text[:300]}"
        if found.group(1).replace("-", "") != apn:
            if apn.startswith("9") and not found.group(1).startswith("9"):    # 900-series: the site shows the main parcel
                return "no_data", f"shows the page of {found.group(1)}"
            return "error", f"got the page of {found.group(1)}"
        return "ok", page_part(p.text)

    scrape_parcels(county, parcel_list(county), fetch, limit=limit)


# --- roll-year check: HTML tax bill, which names the fiscal year (parcelroll/yearcheck.py)

BILL_URL = "https://apps.mptsweb.com/TaxBillv2/Default.aspx"
BILL_FIELDS = ["ASMT", "FiscalYearFrom", "BilMarketLandValue", "BilFixedImprValue", "BilGrowingImprValue",
               "BilStructuralImprValue", "BilPersonalPropValue", "BilPersonalPropMHValue", "BilledExemptionAmt1",
               "BilledExemptionAmt2"]
BILL_SPAN = re.compile(r'id="(' + "|".join(BILL_FIELDS) + r')"[^>]*>([^<]*)<')


def bill_values(page, apn):
    """Tax bill HTML -> yearcheck values, or None without a bill of this parcel."""
    v = dict(BILL_SPAN.findall(page))
    if v.get("ASMT", "").replace("-", "") != apn or not (v.get("FiscalYearFrom") or "").isdigit():
        return None    # no bill, or another parcel's bill
    billed = lambda name: number(v.get(f"Bil{name}")) or 0.0
    return {"year": int(v["FiscalYearFrom"]), "land_assessed_value": billed("MarketLandValue"),
            "improvement_assessed_value": billed("StructuralImprValue") + billed("GrowingImprValue"),
            "other_assessed_value": billed("FixedImprValue") + billed("PersonalPropValue") + billed("PersonalPropMHValue"),
            "exemptions": -sum(number(v.get(f"BilledExemptionAmt{i}")) or 0.0 for i in (1, 2))}    # billed as negatives


def year_values(county, s, apn):
    """Bill of the county.yaml year, or of the year before when that one is not out; None without a bill."""
    name = county.get("year_check.megabyte") or county.get("megabyte")
    for year in (county.year, county.year - 1):
        r = s.get(BILL_URL, timeout=60, params={"County": name, "Asmt": apn, "TaxYear": year, "RollCat": "CS",
                                                "RollYr": "", "RollType": "S", "DisplayType": "HTML"})
        r.raise_for_status()
        if (values := bill_values(r.text, apn)) is not None:
            return values
    return None


def current_values(county, s, apn):
    """Print view values (current roll, no year on the page) for the pre-scrape year check; None without this parcel's page."""
    r = s.get(PRINT_URL.format(county=county.get("megabyte"), apn=apn), timeout=90)
    r.raise_for_status()
    found = PAGE_APN.search(r.text)
    if not found or found.group(1).replace("-", "") != apn:
        return None
    a = assessment(apn, county.county_fips, tables(page_part(r.text)))
    if "land_assessed_value" not in a:
        return None
    return {"land_assessed_value": a["land_assessed_value"], "improvement_assessed_value": a["improvement_assessed_value"],
            "other_assessed_value": a["other_assessed_value"], "exemptions": a["homeowner_exemption"] + a["other_exemption"]}


# --- parse: raw.db + parcels.parquet -> parcels, assessments, characteristics

def number(text):
    """'$1,519.77' / '-7000' / '' -> float or None"""
    text = (text or "").replace("$", "").replace(",", "").strip()
    try:
        return float(text)
    except ValueError:
        return None


def tables(page):
    """Print view -> [(caption, {label: value})] in page order."""
    clean = lambda s: " ".join(html.unescape(s).split())    # labels have double spaces ("Number of  units")
    return [(clean(cap), {clean(k): clean(v) for k, v in ROW.findall(body)}) for cap, body in TABLE.findall(page or "")]


def read_raw(county):
    """raw.db -> {apn: print view tables}; legacy Placer rows ({"bill", "page"} JSON) use the page."""
    out = {}
    for apn, body in sqlite3.connect(county.raw_dir / "raw.db").execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        text = zlib.decompress(body).decode() if body else ""
        out[apn] = tables(json.loads(text)["page"] if text.startswith("{") else text)
    return out


def assessment(apn, fips, page):
    """Roll values from the print view only (current roll; no year on the page); empty without a page."""
    out = {"apn": apn, "county_fips": fips}
    v = next((t for cap, t in page if cap == "Roll Values"), None)
    if v is None:
        return out
    value = lambda k: number(v.get(k)) or 0.0
    land = value("Land")
    improvement = value("Structural Imprv") + value("Growing Imprv.")
    other = value("Fixtures Real Property") + value("Fixtures Personal Property") + value("Personal Property") + value("Manufactured Homes")
    return out | {"land_assessed_value": land, "improvement_assessed_value": improvement, "other_assessed_value": other,
                  "total_assessed_value": land + improvement + other, "homeowner_exemption": value("Homeowners Exemption(HOX)"),
                  "other_exemption": value("Other Exemptions"), "total_taxable_value": number(v.get("Net Assessed Value"))}


HOME_TYPE = re.compile(r"RESID|HOME|SINGLE FAMILY|CONDO|TOWNHOUSE|DUPLEX|TRIPLEX|\(RES\)|\(R/A\)")


def buildings(apn, fips, page, improved=False):
    rows = []
    info = next((t for cap, t in page if cap == "Property Information"), {})
    home_parcel = bool(HOME_TYPE.search(info.get("Property Type", "").upper())) and "PARK" not in info.get("Property Type", "").upper()
    for cap, b in page:
        if cap != "Building Description":
            continue
        home = ("RESID" in b.get("Building Type", "").upper() or (number(b.get("Bedrooms")) or 0) > 0
                or home_parcel)    # building type is often blank; falls back to the parcel property type
        sqft = number(b.get("Building Square Footage")) or None
        full, half = number(b.get("Full Baths")), number(b.get("Half Baths"))
        whole = lambda k: int(number(b.get(k))) if number(b.get(k)) else None
        rows.append({"apn": apn, "county_fips": fips, "building_number": whole("Building Seq. Number"),
                     "building_type": b.get("Building Type") or None, "year_built": whole("Year Built"),
                     "living_area_sqft": sqft if home else None, "building_sqft": None if home else sqft,
                     "bedrooms": number(b.get("Bedrooms")) if home else None,
                     "bathrooms": (full or 0) + 0.5 * (half or 0) if home and (full or half) else None,
                     "units": whole("Number of units"), "garage_sqft": number(b.get("Garage Size")) or None,
                     "fireplaces": int(number(b.get("FirePlaces")) or 0) if b.get("FirePlaces") else None,
                     "pool": b.get("Pools", "").upper() not in ("", "0", "N", "NO") if "Pools" in b else None})
    return unique_buildings(rows, improved)


def unique_buildings(rows, improved=False):
    """Building tables with data, plus numbered empty tables on improved parcels; exact repeats dropped."""
    facts = ("building_type", "year_built", "living_area_sqft", "building_sqft", "bedrooms", "bathrooms", "units", "garage_sqft")
    kept = []
    for r in rows:
        if any(r[k] is not None for k in facts) or r["fireplaces"] or r["pool"]:
            kept.append(r)
        elif improved and r["building_number"]:    # building on record without details; blank template tables have no number
            kept.append(r | {"fireplaces": None, "pool": None})
    return list({tuple(r.items()): r for r in kept}.values())


def situs(info, gis_address):
    """Assessor situs address when it has a house number, else the GIS one."""
    a = re.sub(r"\s*\(unincorporated\)", "", info.get("SitusAddr") or "", flags=re.I).strip()
    if re.match(r"\d", a):
        return a
    g = (gis_address or "").strip()
    return g if g and g != "0" else None


def parse(county):
    fips = county.county_fips
    parcels = pq.read_table(county.inventory_dir / "parcels.parquet").to_pylist()
    raw = read_raw(county)
    info_of = lambda apn: next((t for cap, t in raw.get(apn, []) if cap == "Property Information"), {})
    has_codes = "land_use_code" in parcels[0] if parcels else False    # layer carries the Assessor use codes and names
    codes = collections.defaultdict(collections.Counter)    # Assessor property type -> layer use code
    for p in parcels if has_codes else []:
        if p["land_use_code"] and info_of(p["apn"]).get("Property Type"):
            codes[info_of(p["apn"])["Property Type"]][p["land_use_code"]] += 1
    out = {"parcels": [], "assessments": [], "characteristics": []}    # no sales: the page has the deed but no price
    for p in parcels:
        apn, page = p["apn"], raw.get(p["apn"], [])
        info = info_of(apn)
        acres = number(info.get("Lot Size(Acres)"))
        kind = info.get("Property Type") or None
        if has_codes and p["land_use_code"]:
            use_code, use = p["land_use_code"], p["land_use"]
        elif has_codes:    # blank in the layer: Assessor property type, code of the same type elsewhere in the layer
            use_code, use = codes[kind].most_common(1)[0][0] if codes.get(kind) else None, kind
        else:
            use_code, use = None, kind
        out["parcels"].append({
            "apn": apn, "apn_source": info.get("Assessor Parcel Number(APN)"), "county_fips": fips,
            "address": situs(info, p.get("address")), "lat": p.get("lat"), "lon": p.get("lon"),
            "lot_sqft": number(info.get("Lot Size(SqFt)")) or (round(acres * 43560) if acres else None),
            "land_use_code": use_code, "land_use": use,
            "tax_rate_area": info.get("Tax Rate Area(TRA)") or p.get("tax_rate_area"), "neighborhood": p.get("neighborhood")})
        value = assessment(apn, fips, page)    # ArcGIS land / improvement stay in parcels.parquet only
        out["assessments"].append(value)
        out["characteristics"] += buildings(apn, fips, page, improved=(value.get("improvement_assessed_value") or 0) > 0)
    for name, s in (("parcels", schema.PARCELS), ("assessments", schema.ASSESSMENTS),
                    ("characteristics", schema.CHARACTERISTICS)):
        if name == "characteristics" and not out[name]:    # county shows no building section (Yolo)
            county.curated(name).unlink(missing_ok=True)
            continue
        schema.write(pa.Table.from_pylist(out[name], s), s, county.curated(name))
    print(f"  {len(parcels):,} parcels, {len(raw):,} with an Assessor page")
