"""Sonoma raw.parquet (CRA ArcGIS layer) -> curated parcels, assessments, characteristics, sales."""

from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq

from parcelroll import schema


def run(county):
    out = {"parcels": [], "assessments": [], "characteristics": [], "sales": []}
    seen, other_year = set(), 0
    for batch in pq.ParquetFile(county.raw_dir / "raw.parquet").iter_batches(10_000):
        for r in batch.to_pylist():
            apn = (r["Asmt"] or "").strip()
            if not apn or apn in seen:    # no assessment (roads, water) / extra polygon of the same parcel
                continue
            seen.add(apn)
            fips = county.county_fips
            out["parcels"].append(parcel(apn, fips, r))
            if r["Value601RollYear"] == county.year:
                out["assessments"].append(assessment(apn, fips, r))
            else:    # roll values of another year are not used
                other_year += 1
                out["assessments"].append({"apn": apn, "county_fips": fips})
            out["characteristics"] += buildings(apn, fips, r)
            out["sales"] += sales(apn, fips, r)
    for name, s in (("parcels", schema.PARCELS), ("assessments", schema.ASSESSMENTS),
                    ("characteristics", schema.CHARACTERISTICS), ("sales", schema.SALES)):
        schema.write(pa.Table.from_pylist(out[name], s), s, county.curated(name))
    print(f"  {len(seen):,} parcels, {other_year:,} without {county.year} roll values")


def text(v):
    return (v or "").strip() or None


def day(ms):
    return date(1970, 1, 1) + timedelta(milliseconds=ms) if ms else None    # also before 1970 (negative)


def parcel(apn, fips, r):
    street, city = text(r["SitusFormatted1"]), text(r["SitusFormatted2"])
    acres = r["LandSizeAcres"]
    return {"apn": apn, "county_fips": fips,
            "address": " ".join(x for x in (street, city) if x) if street and r["SitusStreetNo"] else None,
            "lat": r["Lat"], "lon": r["Long"],
            "lot_sqft": r["LandSizeSqft"] or (round(acres * 43560) if acres else None),
            "land_use_code": text(r["UseCode"]), "land_use": text(r["UseCodeDescription"]),
            "tax_rate_area": text(r["TaxRateArea"])}


def assessment(apn, fips, r):
    v = lambda k: r[k] or 0.0
    land = v("Value601Land")
    improvement = v("Value601Structure") + v("Value601Growing")
    other = v("Value601Fixtures") + v("Value601FixturesRP") + v("Value601PPBusiness") + v("Value601PPMobileHome")
    return {"apn": apn, "county_fips": fips, "land_assessed_value": land, "improvement_assessed_value": improvement,
            "other_assessed_value": other, "total_assessed_value": land + improvement + other,
            "homeowner_exemption": v("Value601ExemptionHomeowner"), "other_exemption": v("Value601ExemptionOther"),
            "total_taxable_value": r["Value601NetValue"]}


def buildings(apn, fips, r):
    rows = []
    if r["BuildingIsPrimary"]:
        kind = text(r["UseCodeType"])    # Residential / Commercial / ...; bedroom count decides when blank
        home = kind == "Residential" if kind else (r["BuildingPrimaryBedRooms"] or 0) > 0
        size = r["BuildingPrimarySize"] or None
        full, half = r["BuildingPrimaryBaths"], r["BuildingPrimaryHalfBaths"]
        rows.append({"apn": apn, "county_fips": fips, "building_number": 1, "building_type": "primary",
                     "year_built": r["BuildingPrimaryYearBuilt"] or None,
                     "effective_year": r["BuildingPrimaryEffectiveYear"] or None,
                     "living_area_sqft": size if home else None, "building_sqft": None if home else size,
                     "bedrooms": r["BuildingPrimaryBedRooms"] if home else None,
                     "bathrooms": (full or 0) + 0.5 * (half or 0) if home and (full or half) else None,
                     "units": r["BuildingPrimaryUnitCount"] or None, "stories": r["BuildingPrimaryStories"] or None,
                     "total_rooms": r["BuildingPrimaryTotalRooms"] or None,
                     "grade": text(r["BuildingPrimaryQualityClass"]),
                     "garage_sqft": r["BuildingPrimaryGrgeAttached"] or None,
                     "carport_sqft": r["BuildingPrimaryCarport"] or None,
                     "fireplaces": r["BuildingPrimaryFirePlaces"], "pool": bool(r["HasPool"])})
    if r["BuildingIsSecondary"]:    # one summary row for all secondary buildings
        rows.append({"apn": apn, "county_fips": fips, "building_number": 2,
                     "building_type": f"secondary ({r['BuildingSecondaryCount'] or 0} buildings)",
                     "building_sqft": r["BuildingSecondarySize"] or None,
                     "units": r["BuildingSecondaryUnitCount"] or None,
                     "garage_sqft": ((r["BuildingSecondaryGrgeAttached"] or 0) + (r["BuildingSecondaryGrgeDetached"] or 0)) or None,
                     "carport_sqft": r["BuildingSecondaryCarport"] or None})
    return rows


def sales(apn, fips, r):
    rows = []
    for date, doc, price, kind, multi in (
            ("SaleRecordingDate", "SaleDocNum", "SaleSalesPrice", "SaleTranserType", "SaleMultiParcel"),
            ("SalePriorRecordingDate", "SalePriorDocNum", "SalePriorSalesPrice", "SalePriorTransferType", "SalePriorMultiParcel")):
        if r[price] and r[price] > 0:
            rows.append({"apn": apn, "county_fips": fips, "sale_date": day(r[date]), "document_number": text(r[doc]),
                         "sale_price": r[price] or None, "deed_type": (text(r[kind]) or "").upper() or None,
                         "num_parcels": None if r[multi] else 1})    # multi-parcel: count not published
    return rows
