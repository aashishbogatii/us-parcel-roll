"""LA raw.parquet (ArcGIS values) + raw.db (portal) -> curated parcels, assessments_final, characteristics, sales."""

import json
import sqlite3
import zlib
from datetime import date

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema

EXTRA = pa.schema([("apn", pa.string()), ("lot_sqft", pa.float64()), ("land_use_code", pa.string()),
                   ("land_use", pa.string()), ("zoning", pa.string()), ("tax_rate_area", pa.string()),
                   ("neighborhood", pa.string())])
CHUNK = 200_000


def number(value):
    """'1,520' / 1520 / '' / '0' -> float or None (0 counts as missing)."""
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


def buildings(apn, fips, parcel):
    rows = []
    for sp in parcel.get("SubParts") or []:
        home = sp.get("DesignType1stDigit") == "Residential"
        sqft = number(sp.get("SqftMain"))
        sub = text(sp.get("SubPartNumber")) or ""
        rows.append({
            "apn": apn, "county_fips": fips,
            "building_number": int(sub[:2]) if sub[:2].isdigit() else None,
            "building_type": text(sp.get("DesignType2ndDigit")),
            "year_built": whole(sp.get("YearBuilt")), "effective_year": whole(sp.get("EffectiveYear")),
            "living_sqft": sqft if home else None, "building_sqft": None if home else sqft,
            "bedrooms": number(sp.get("NumOfBeds")) if home else None,
            "bathrooms": number(sp.get("NumOfBaths")) if home else None,
            "units": whole(sp.get("NumOfUnits")), "grade": text(sp.get("QualityClass")),
        })
    return rows


def sales(apn, fips, history):
    rows = []
    for s in history or []:
        recorded, doc = text(s.get("RecordingDate")), text(s.get("DocumentNumber"))    # MM/DD/YYYY
        price = number(s.get("DTTSalePrice"))
        rows.append({
            "apn": apn, "county_fips": fips,
            "sale_date": date(int(recorded[6:]), int(recorded[:2]), int(recorded[3:5])) if recorded and len(recorded) == 10 else None,
            "sale_price": price if price and price >= 100 else None,    # $9 / blank = no transfer tax paid
            "document_number": f"{recorded[6:]}{doc}" if recorded and doc else doc,    # recorder number: year + document
            "num_parcels": whole(s.get("NumberOfParcels")),
            "deed_type": text(s.get("DocumentTypeDesc")),
        })
    return rows


class Writer:
    """Write rows in chunks to a parquet file with a fixed schema."""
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
    arcgis = f"read_parquet('{(county.raw_dir / 'raw.parquet').as_posix()}', hive_partitioning = false)"
    con = duckdb.connect()
    con.execute(f"""CREATE VIEW arc AS FROM {arcgis} WHERE Roll_Year = '{county.year}' AND AIN IS NOT NULL
                    QUALIFY row_number() OVER (PARTITION BY AIN) = 1""")
    schema.write(con.sql(f"""
        SELECT AIN AS apn, '{fips}' AS county_fips,
               coalesce(Roll_LandValue, 0) AS land_assessed_value, coalesce(Roll_ImpValue, 0) AS improvement_assessed_value,
               coalesce(Roll_PersPropValue, 0) + coalesce(Roll_FixtureValue, 0) AS other_assessed_value,
               land_assessed_value + improvement_assessed_value + other_assessed_value AS total_assessed_value,
               coalesce(Roll_HomeOwnersExemp, 0) AS homeowner_exemption,
               coalesce(Roll_RealEstateExemp, 0) + coalesce(Roll_PersPropExemp, 0) + coalesce(Roll_FixtureExemp, 0) AS other_exemption,
               total_assessed_value - homeowner_exemption - other_exemption AS total_taxable_value
        FROM arc ORDER BY apn""").to_arrow_table(), schema.ASSESSMENTS, county.curated("assessments_final"))

    extra_path = county.raw_dir / "_portal_parcels.parquet"
    extra = Writer(extra_path, EXTRA)
    chars = Writer(county.curated("characteristics"), schema.CHARACTERISTICS)
    sold = Writer(county.curated("sales"), schema.SALES)
    db_path = county.raw_dir / "raw.db"
    if db_path.exists():
        for apn, body in sqlite3.connect(db_path).execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
            j = json.loads(zlib.decompress(body))
            p = j["detail"].get("Parcel") or {}
            extra.add([{"apn": apn, "lot_sqft": number(p.get("UsableSqftLot")) or number(p.get("SqftLot")),
                        "land_use_code": text(p.get("UseCode")), "land_use": text(p.get("UseType")),
                        "zoning": text(p.get("ZoningPDB")), "tax_rate_area": text(p.get("TaxRateArea")),
                        "neighborhood": text(p.get("Cluster"))}])
            chars.add(buildings(apn, fips, p))
            sold.add(sales(apn, fips, j["ownership"].get("Parcel_OwnershipHistory")))
    else:
        print("  no raw.db: parcels without portal fields, no characteristics or sales (run scrape first)")
    for w in (extra, chars, sold):
        w.close()

    schema.write(con.sql(f"""
        SELECT a.AIN AS apn, '{fips}' AS county_fips, nullif(trim(a.SitusFullAddress), '') AS address,
               nullif(a.CENTER_LAT, 0) AS lat, nullif(a.CENTER_LON, 0) AS lon,
               e.lot_sqft, e.land_use_code, e.land_use, e.zoning, e.tax_rate_area, e.neighborhood
        FROM arc a LEFT JOIN read_parquet('{extra_path.as_posix()}') e ON e.apn = a.AIN
        ORDER BY apn""").to_arrow_table(), schema.PARCELS, county.curated("parcels"))
    extra_path.unlink()
