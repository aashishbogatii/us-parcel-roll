"""Fresno raw.parquet (county parcel layer with the Assessor's roll values) -> curated parcels, assessments."""

import duckdb

from parcelroll import schema


def run(county):
    con = duckdb.connect()
    con.execute(f"""CREATE VIEW raw AS SELECT * FROM read_parquet('{(county.raw_dir / 'raw.parquet').as_posix()}')
                    WHERE regexp_full_match(APN, '[0-9]{{8}}[A-Z]?')
                    QUALIFY row_number() OVER (PARTITION BY APN ORDER BY ASSESS_LAND_VAL IS NULL, OBJECTID) = 1""")
    clean = lambda col: f"nullif(regexp_replace(trim({col}), '\\s+', ' ', 'g'), '')"
    fips = county.county_fips

    parcels = con.sql(f"""
        SELECT APN AS apn, concat_ws('-', APN[1:3], APN[4:6], APN[7:]) AS apn_source, '{fips}' AS county_fips,
               CASE WHEN {clean('SITEADDRESS1')} IS NOT NULL
                    THEN concat_ws(' ', {clean('SITEADDRESS1')}, {clean('SITEADDRESS2')}) END AS address,
               LATITUDE AS lat, LONGITUDE AS lon, round(nullif(LOT_AREA, 0) * 43560) AS lot_sqft,
               {clean('USE_PRIMARY')} AS land_use_code, {clean('TAX_AREA_CODE')} AS tax_rate_area
        FROM raw ORDER BY apn""").to_arrow_table()

    assessments = con.sql(f"""
        SELECT APN AS apn, '{fips}' AS county_fips, ASSESS_LAND_VAL AS land_assessed_value,
               ASSESS_IMP_VAL AS improvement_assessed_value, PERS_PROP_VAL AS other_assessed_value,
               coalesce(ASSESS_LAND_VAL, 0) + coalesce(ASSESS_IMP_VAL, 0) + coalesce(PERS_PROP_VAL, 0) AS total_assessed_value,
               coalesce(HOMEOWNER_EXEMP, 0) AS homeowner_exemption
        FROM raw WHERE ASSESS_LAND_VAL IS NOT NULL OR ASSESS_IMP_VAL IS NOT NULL
        ORDER BY apn""").to_arrow_table()

    for name, s, table in (("parcels", schema.PARCELS, parcels), ("assessments", schema.ASSESSMENTS, assessments)):
        schema.write(table, s, county.curated(name))
