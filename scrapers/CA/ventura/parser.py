"""Ventura raw.parquet (county parcel layer with the Assessor's values) -> curated parcels, assessments."""

import duckdb

from parcelroll import schema


def run(county):
    con = duckdb.connect()
    con.execute(f"""CREATE VIEW raw AS SELECT * FROM read_parquet('{(county.raw_dir / 'raw.parquet').as_posix()}')
                    WHERE regexp_full_match(APN10, '[0-9]{{10}}') AND APN_SUFFIX IS NOT NULL
                    QUALIFY row_number() OVER (PARTITION BY APN10 ORDER BY L_V IS NULL, OBJECTID) = 1""")
    text = lambda col: f"nullif(regexp_replace(trim({col}), '\\s+', ' ', 'g'), '')"
    num = lambda col: f"try_cast(trim({col}) AS DOUBLE)"
    fips = county.county_fips

    parcels = con.sql(f"""
        SELECT APN10 AS apn, concat_ws('-', APN10[1:3], APN10[4:4], APN10[5:7], APN10[8:10]) AS apn_source,
               '{fips}' AS county_fips, {text('SITUS')} AS address, lat, lon,
               round(nullif({num('ACREAGE')}, 0) * 43560) AS lot_sqft, {text('TRA')} AS tax_rate_area,
               {text('NGH')} AS neighborhood
        FROM raw ORDER BY apn""").to_arrow_table()

    assessments = con.sql(f"""
        SELECT APN10 AS apn, '{fips}' AS county_fips, {num('L_V')} AS land_assessed_value,
               {num('I_V')} AS improvement_assessed_value,
               coalesce({num('L_V')}, 0) + coalesce({num('I_V')}, 0) AS total_assessed_value
        FROM raw WHERE L_V IS NOT NULL OR I_V IS NOT NULL
        ORDER BY apn""").to_arrow_table()

    for name, s, table in (("parcels", schema.PARCELS, parcels), ("assessments", schema.ASSESSMENTS, assessments)):
        schema.write(table, s, county.curated(name))
