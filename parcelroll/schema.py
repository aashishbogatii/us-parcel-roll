"""Columns of the curated files: the same for every state and county.

A column is left empty (null) when a county doesn't publish it; values are never estimated.

curated/<state>/<county>/<year>/
    parcels.parquet                  one row per parcel
    assessments.parquet              one row per parcel: the roll values (counties with one roll a year)
    assessments_<stage>.parquet      counties with stages instead (Cook: mailed, certified, final)
    characteristics.parquet          one row per building
    sales.parquet                    one row per parcel and sale
    fields.parquet                   how full each column is, against the county's declared fields
"""

import pyarrow as pa
import pyarrow.parquet as pq

S, F, I, B = pa.string(), pa.float64(), pa.int64(), pa.bool_()

PARCELS = pa.schema([
    ("apn", S), ("county_fips", S), ("address", S), ("lat", F), ("lon", F),
    ("lot_sqft", F),
    ("land_use_code", S), ("land_use", S),    # the county's use or class code and its description
    ("zoning", S),
    ("tax_rate_area", S),                     # tax code / tax rate area: which tax rates apply
    ("neighborhood", S),                      # assessor's neighborhood code
])

ASSESSMENTS = pa.schema([("apn", S), ("county_fips", S)] + [(name, F) for name in (
    "land_assessed_value", "improvement_assessed_value", "other_assessed_value", "total_assessed_value",
    "land_market_value", "improvement_market_value", "total_market_value",
    "homeowner_exemption", "home_improvement_exemption", "other_exemption",
    "total_taxable_value", "total_tax")])

ASSESSMENT_STAGES = ("mailed", "certified", "final")    # file suffix: assessments_<stage>.parquet

CHARACTERISTICS = pa.schema([
    ("apn", S), ("county_fips", S),
    ("building_number", I), ("building_type", S),
    ("year_built", I), ("effective_year", I),
    ("living_area_sqft", F),                                  # finished living area (homes)
    ("building_sqft", F),                                     # whole building, gross (commercial, apartments)
    ("bedrooms", F), ("bathrooms", F),                        # bathrooms: full + 0.5 per half bath
    ("units", I), ("stories", F), ("total_rooms", I),
    ("grade", S), ("condition", S),                           # construction quality / condition, as the county words it
    ("heating", S), ("cooling", S), ("roof_type", S), ("exterior_wall", S),    # as the county words them
    ("garage_spaces", F), ("garage_sqft", F), ("carport_spaces", F), ("carport_sqft", F),
    ("basement_type", S), ("total_basement_sqft", F), ("finished_basement_sqft", F),
    ("fireplaces", I), ("pool", B),
])

SALES = pa.schema([
    ("apn", S), ("county_fips", S),
    ("sale_date", pa.date32()),
    ("sale_price", F),          # price of the whole deal, repeated on each parcel of a multi-parcel sale
    ("document_number", S),     # recorded deed number: the same on every parcel of one deal
    ("num_parcels", I),         # parcels in the deal (1 = single-parcel sale)
    ("deed_type", S),
])


FIELDS = pa.schema([    # fields.parquet: one row per curated file and column (parcelroll/profile.py)
    ("file", S), ("field", S), ("rows", I), ("filled", I), ("filled_pct", F),
    ("declared", B),        # listed under fields: in county.yaml (empty when the county has no list yet)
    ("status", S),          # ok / missing (declared, empty) / not_provided / unexpected (filled, not declared) / undeclared
])


def write(table, schema, path):
    """Write an arrow table with exactly these columns, in this order and type (missing ones become null)."""
    columns = [table[f.name].cast(f.type) if f.name in table.column_names else pa.nulls(len(table), f.type)
               for f in schema]
    pq.write_table(pa.Table.from_arrays(columns, schema=schema), path, compression="zstd")
    print(f"  {len(table):,} rows -> {path}")
