"""Contra Costa raw.parquet (CCMAP Assessment Parcels) -> curated parcels, assessments, characteristics."""

import duckdb

from parcelroll import schema

EXTENT = (37.6, 38.2, -122.5, -121.4)    # lat min / max, lon min / max: centroids outside come from broken shapes


def run(county):
    con = duckdb.connect()
    con.execute(f"""CREATE VIEW raw AS SELECT * FROM read_parquet('{(county.raw_dir / 'raw.parquet').as_posix()}')
                    WHERE regexp_full_match(APN, '[0-9]{{9}}')
                    QUALIFY row_number() OVER (PARTITION BY APN ORDER BY LAND_VALUE IS NULL, OBJECTID) = 1""")
    text = lambda col: f"nullif(trim({col}), '')"
    num = lambda col: f"nullif(try_cast(trim({col}) AS DOUBLE), 0)"
    fips, (lat0, lat1, lon0, lon1) = county.county_fips, EXTENT
    inside = f"lat BETWEEN {lat0} AND {lat1} AND lon BETWEEN {lon0} AND {lon1}"

    parcels = con.sql(f"""
        SELECT APN AS apn, parcel_dashes AS apn_source, '{fips}' AS county_fips,
               CASE WHEN S_STR_NBR IS NOT NULL THEN {text('full_address_display')} END AS address,
               CASE WHEN {inside} THEN lat END AS lat, CASE WHEN {inside} THEN lon END AS lon,
               coalesce(nullif(TOT_AREA, 0), round(nullif(ACREAGE, 0) * 43560)) AS lot_sqft,
               USE_CODE::VARCHAR AS land_use_code, {text('Description')} AS land_use, {text('TRA')} AS tax_rate_area
        FROM raw ORDER BY apn""").to_arrow_table()

    exemption = lambda code: f"""coalesce(CASE WHEN XMP_CODE1 {code} THEN XMP_AMT1 END, 0)
                                 + coalesce(CASE WHEN XMP_CODE2 {code} THEN XMP_AMT2 END, 0)"""
    assessments = con.sql(f"""
        SELECT apn, county_fips, land, improvement, other, total, hox, oth,
               greatest(total - hox - oth, 0) AS total_taxable_value
        FROM (SELECT APN AS apn, '{fips}' AS county_fips, LAND_VALUE AS land, IMP_VAL AS improvement, PER_PRPTY AS other,
                     coalesce(LAND_VALUE, 0) + coalesce(IMP_VAL, 0) + coalesce(PER_PRPTY, 0) AS total,
                     {exemption("= 'HO'")} AS hox, {exemption("<> 'HO'")} AS oth
              FROM raw WHERE LAND_VALUE IS NOT NULL OR IMP_VAL IS NOT NULL)
        ORDER BY apn""").to_arrow_table().rename_columns(
        ["apn", "county_fips", "land_assessed_value", "improvement_assessed_value", "other_assessed_value",
         "total_assessed_value", "homeowner_exemption", "other_exemption", "total_taxable_value"])

    characteristics = con.sql(f"""
        SELECT * FROM (
            SELECT APN AS apn, '{fips}' AS county_fips, 1 AS building_number,
                   CASE WHEN {num('coalesce(YR_HS_BLT, YR_BUILT)')} >= 1800
                        THEN try_cast({num('coalesce(YR_HS_BLT, YR_BUILT)')} AS INT) END AS year_built,
                   {num('TLA')} AS living_area_sqft, nullif(BLDG_SQFT, 0) AS building_sqft
            FROM raw)
        WHERE year_built IS NOT NULL OR living_area_sqft IS NOT NULL OR building_sqft IS NOT NULL
        ORDER BY apn""").to_arrow_table()

    for name, s, table in (("parcels", schema.PARCELS, parcels), ("assessments", schema.ASSESSMENTS, assessments),
                           ("characteristics", schema.CHARACTERISTICS, characteristics)):
        schema.write(table, s, county.curated(name))
