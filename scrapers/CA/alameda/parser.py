"""Alameda raw.parquet -> curated assessment.parquet."""

import math

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll.config import CURATED_SCHEMA

COLUMNS = ["APN", "SitusAddress", "CENTROID_X", "CENTROID_Y", "Land", "Imps", "CLCALand", "CLCAImps",
           "HOEX", "OTEX", "TotalNetValue"]
R = 6378137.0    # Web Mercator radius, m


def run(county):
    seen = set()
    with pq.ParquetWriter(county.curated_file, CURATED_SCHEMA) as out:
        for batch in pq.ParquetFile(county.raw_dir / "raw.parquet").iter_batches(10_000, columns=COLUMNS):
            rows = []
            for r in batch.to_pylist():
                if r["APN"] in seen or r["TotalNetValue"] is None:    # duplicate / no roll data
                    continue
                seen.add(r["APN"])
                rows.append(row(r, county))
            out.write_table(pa.Table.from_pylist(rows, CURATED_SCHEMA))
    print(f"  {len(seen):,} parcels -> {county.curated_file}")


def lat_lon(x, y):
    if x is None or y is None:
        return None, None
    return math.degrees(2 * math.atan(math.exp(y / R)) - math.pi / 2), math.degrees(x / R)


def row(r, county):
    land = (r["Land"] or 0) + (r["CLCALand"] or 0)
    improvement = (r["Imps"] or 0) + (r["CLCAImps"] or 0)
    homeowner, other_exemption = r["HOEX"] or 0, r["OTEX"] or 0
    total = r["TotalNetValue"] + homeowner + other_exemption
    lat, lon = lat_lon(r["CENTROID_X"], r["CENTROID_Y"])
    return {
        "apn": r["APN"],
        "county_fips": county.county_fips,
        "address": (r["SitusAddress"] or "").strip() or None,
        "lat": lat,
        "lon": lon,
        "land_assessed_value": land,
        "improvement_assessed_value": improvement,
        "other_assessed_value": total - land - improvement,    # fixtures / personal property
        "total_assessed_value": total,
        "homeowner_exemption": homeowner,
        "other_exemption": other_exemption,
        "total_taxable_value": r["TotalNetValue"],
    }
