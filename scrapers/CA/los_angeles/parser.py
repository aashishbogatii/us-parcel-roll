"""LA raw.parquet -> curated assessment.parquet."""

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA

COLUMNS = ["AIN", "Roll_Year", "SitusFullAddress", "CENTER_LAT", "CENTER_LON", "Roll_LandValue", "Roll_ImpValue",
           "Roll_PersPropValue", "Roll_FixtureValue", "Roll_HomeOwnersExemp", "Roll_RealEstateExemp",
           "Roll_PersPropExemp", "Roll_FixtureExemp"]


def run(county):
    seen = set()
    with pq.ParquetWriter(county.curated_file, CURATED_SCHEMA) as out:
        for batch in pq.ParquetFile(county.raw_dir / "raw.parquet").iter_batches(10_000, columns=COLUMNS):
            rows = []
            for r in batch.to_pylist():
                if not r["AIN"] or r["AIN"] in seen or r["Roll_Year"] != str(county.year):
                    continue
                seen.add(r["AIN"])
                rows.append(row(r, county))
            out.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA))
    print(f"  {len(seen):,} parcels -> {county.curated_file}")


def row(r, county):
    land = r["Roll_LandValue"] or 0
    improvement = r["Roll_ImpValue"] or 0
    other = (r["Roll_PersPropValue"] or 0) + (r["Roll_FixtureValue"] or 0)
    homeowner = r["Roll_HomeOwnersExemp"] or 0
    other_exemption = (r["Roll_RealEstateExemp"] or 0) + (r["Roll_PersPropExemp"] or 0) + (r["Roll_FixtureExemp"] or 0)
    total = land + improvement + other
    return {
        "apn": r["AIN"],
        "county_fips": county.county_fips,
        "address": r["SitusFullAddress"],
        "lat": r["CENTER_LAT"] or None,    # 0 = no location
        "lon": r["CENTER_LON"] or None,
        "land_assessed_value": land,
        "improvement_assessed_value": improvement,
        "other_assessed_value": other,
        "total_assessed_value": total,
        "homeowner_exemption": homeowner,
        "other_exemption": other_exemption,
        "total_taxable_value": total - homeowner - other_exemption,
    }
