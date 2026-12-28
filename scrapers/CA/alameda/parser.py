"""Alameda raw.parquet (assessor ArcGIS layer) -> curated parcels, assessments_final."""

import math

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema

COLUMNS = ["APN", "SitusAddress", "CENTROID_X", "CENTROID_Y", "Land", "Imps", "CLCALand", "CLCAImps",
           "HOEX", "OTEX", "TotalNetValue", "UseCode", "TRAPrimary"]
R = 6378137.0    # Web Mercator radius, m


def run(county):
    seen, parcels, assessments = set(), [], []
    for batch in pq.ParquetFile(county.raw_dir / "raw.parquet").iter_batches(10_000, columns=COLUMNS):
        for r in batch.to_pylist():
            if r["APN"] in seen or r["TotalNetValue"] is None:    # duplicate / no roll data
                continue
            seen.add(r["APN"])
            parcels.append(parcel(r, county))
            assessments.append(assessment(r, county))
    schema.write(pa.Table.from_pylist(parcels, schema.PARCELS), schema.PARCELS, county.curated("parcels"))
    schema.write(pa.Table.from_pylist(assessments, schema.ASSESSMENTS), schema.ASSESSMENTS, county.curated("assessments_final"))


def lat_lon(x, y):
    if x is None or y is None:
        return None, None
    return math.degrees(2 * math.atan(math.exp(y / R)) - math.pi / 2), math.degrees(x / R)


def parcel(r, county):
    lat, lon = lat_lon(r["CENTROID_X"], r["CENTROID_Y"])
    return {"apn": r["APN"], "county_fips": county.county_fips, "address": (r["SitusAddress"] or "").strip() or None,
            "lat": lat, "lon": lon, "land_use_code": (r["UseCode"] or "").strip() or None,
            "tax_rate_area": (r["TRAPrimary"] or "").strip() or None}


def assessment(r, county):
    land = (r["Land"] or 0) + (r["CLCALand"] or 0)
    improvement = (r["Imps"] or 0) + (r["CLCAImps"] or 0)
    homeowner, other_exemption = r["HOEX"] or 0, r["OTEX"] or 0
    total = r["TotalNetValue"] + homeowner + other_exemption
    return {"apn": r["APN"], "county_fips": county.county_fips, "land_assessed_value": land,
            "improvement_assessed_value": improvement,
            "other_assessed_value": total - land - improvement,    # fixtures / personal property
            "total_assessed_value": total, "homeowner_exemption": homeowner, "other_exemption": other_exemption,
            "total_taxable_value": r["TotalNetValue"]}
