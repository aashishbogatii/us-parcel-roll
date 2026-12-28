"""Sacramento raw.db (assessor API JSON) -> curated parcels, assessments_final, characteristics, sales."""

import json
import sqlite3
import zlib
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema

CHUNK = 200_000


def number(value):
    """'1,102' / 1102 / '' / '0' -> float or None (0 counts as missing)."""
    try:
        value = float(str(value).replace(",", "").strip())
    except ValueError:
        return None
    return value or None


def whole(value):
    value = number(value)
    return int(value) if value else None


def text(value):
    value = str(value or "").strip()
    return value or None


def assessment(apn, fips, v):
    other = (v.get("PersonalProperty") or 0) + (v.get("Fixtures") or 0)
    total = (v.get("Land") or 0) + (v.get("Structure") or 0) + other
    homeowner, other_exemption = v.get("HomeOwnerExemption") or 0, v.get("OtherExemption") or 0
    return {"apn": apn, "county_fips": fips, "land_assessed_value": v.get("Land"),
            "improvement_assessed_value": v.get("Structure"), "other_assessed_value": other,
            "total_assessed_value": total, "homeowner_exemption": homeowner, "other_exemption": other_exemption,
            "total_taxable_value": total - homeowner - other_exemption}


def parcel(apn, fips, p, zones):
    centroid = (p.get("Geometry") or {}).get("centroid") or {}
    street, city = text(p.get("SitusAddress1")), text(p.get("SitusAddress2"))
    codes = list(dict.fromkeys(z["ZoningCode"].strip() for z in zones or [] if text(z.get("ZoningCode"))))
    return {"apn": apn, "county_fips": fips, "address": ", ".join(x for x in (street, city) if x) if street else None,
            "lat": centroid.get("Y"), "lon": centroid.get("X"), "lot_sqft": number(p.get("LotSize")),
            "land_use_code": text(p.get("LandUseCode")), "zoning": "; ".join(codes) or None,
            "tax_rate_area": text(p.get("TaxRateAreaCode")), "neighborhood": text(p.get("NeighborhoodCode"))}


def buildings(apn, fips, chars):
    rows = []
    res, comm = (chars or {}).get("resChars"), (chars or {}).get("commChars")
    if res:
        lot = {"garage_sqft": number(res.get("GARAGE_AREA")), "garage_spaces": number(res.get("PARKING_SPACES")),
               "pool": res.get("POOL_YN") == "1"}    # parcel-level: on the first building only
        for i, b in enumerate(res.get("BuildingCharacteristics") or []):
            rows.append({"apn": apn, "county_fips": fips, "building_number": whole(b.get("HOME_INSTANCE")),
                         "building_type": text(b.get("TYPE_OF_HOME")), "year_built": whole(b.get("YEAR_BUILT")),
                         "effective_year": whole(b.get("EFFECTIVE_YEAR_BUILT")),
                         "living_sqft": number(b.get("TOTAL_LIVING_SQ_FT")), "bedrooms": number(b.get("BEDROOM_COUNT")),
                         "bathrooms": number(b.get("TOTAL_BATH_COUNT")),
                         "finished_basement_sqft": number(b.get("FINISHED_BASEMENT_AREA")), **(lot if i == 0 else {})})
    if comm:
        rows.append({"apn": apn, "county_fips": fips, "building_number": 1, "building_type": "Commercial",
                     "year_built": whole(comm.get("YEAR_BUILT_COMM")), "effective_year": whole(comm.get("EFFECTIVE_YEAR_COMM")),
                     "building_sqft": number(comm.get("BUILDING_SF")), "stories": number(comm.get("NUMBER_OF_STORIES_COMM")),
                     "grade": text(comm.get("QUALITY_CLASS"))})
    return rows


def last_deed(apn, fips, p):
    day = text(p.get("DocumentDate"))
    if not day or day[:4] < "1900":    # 1850-09-09 = no deed on record
        return []
    book, page = text(p.get("DocumentBook")), text(p.get("DocumentPage"))
    return [{"apn": apn, "county_fips": fips, "sale_date": date.fromisoformat(day[:10]),
             "document_number": f"{book}{page}" if book and page else None,    # recorder book (date) + page
             "deed_type": text(p.get("DocumentTypeDescription"))}]


class Writer:
    """Rows -> parquet in chunks, with a fixed schema."""
    def __init__(self, path, schema_):
        self.path, self.schema, self.rows, self.n = path, schema_, [], 0
        self.out = pq.ParquetWriter(path, schema_, compression="zstd")

    def add(self, rows):
        self.rows += rows
        if len(self.rows) >= CHUNK:
            self.flush()

    def flush(self):
        if self.rows:
            self.out.write_table(pa.Table.from_pylist(self.rows, self.schema))
            self.n, self.rows = self.n + len(self.rows), []

    def close(self):
        self.flush()
        self.out.close()
        print(f"  {self.n:,} rows -> {self.path}")


def run(county):
    fips = county.county_fips
    out = {name: Writer(county.curated(name), s) for name, s in (
        ("parcels", schema.PARCELS), ("assessments_final", schema.ASSESSMENTS),
        ("characteristics", schema.CHARACTERISTICS), ("sales", schema.SALES))}
    for apn, body in sqlite3.connect(county.raw_dir / "raw.db").execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
        j = json.loads(zlib.decompress(body))
        p = j.get("parcel") or {}
        out["parcels"].add([parcel(apn, fips, p, j.get("zones"))])
        if j["values"].get("RollYear") == str(county.year):
            out["assessments_final"].add([assessment(apn, fips, j["values"])])
        out["characteristics"].add(buildings(apn, fips, j.get("chars")))
        out["sales"].add(last_deed(apn, fips, p))
    for w in out.values():
        w.close()
