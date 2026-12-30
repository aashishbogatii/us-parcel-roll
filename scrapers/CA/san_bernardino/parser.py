"""San Bernardino raw files -> curated parcels, assessments, characteristics (no sale prices published)."""

import duckdb

from parcelroll import schema

HOX = 7000.0    # homeowners' exemption


def run(county):
    raw = county.raw_dir.as_posix()
    con = duckdb.connect()
    text = lambda name: f"read_csv('{raw}/{name}.txt', delim='~', header=true, all_varchar=true, quote='', ignore_errors=true)"
    con.execute(f"CREATE TABLE roll AS SELECT * FROM {text('roll')}")
    con.execute(f"CREATE TABLE chars AS SELECT * FROM {text('characteristics')}")
    # one address per 9-digit APN: current, then without a unit number
    con.execute(f"""CREATE TABLE addr AS
        SELECT trim(PRCLNUM) AS apn9, any_value(address ORDER BY rank) AS address, any_value(lat ORDER BY rank) AS lat,
               any_value(lon ORDER BY rank) AS lon
        FROM (SELECT *, concat_ws(' ', trim(FULLADDR), nullif(trim(MUNICIPALITY), ''), nullif(trim(ROV_ZIPC), '')) AS address,
                     (STATUS <> 'Current')::INT * 2 + (nullif(trim(UNITID), '') IS NOT NULL)::INT AS rank
              FROM read_parquet('{raw}/address_points.parquet') WHERE trim(PRCLNUM) <> '' AND trim(FULLADDR) <> '')
        GROUP BY 1""")
    con.execute(f"""CREATE TABLE pl AS SELECT trim(APN) AS apn9, any_value(nullif(trim(NEIGHBOR), '')) AS neighborhood,
        any_value(Latitude::DOUBLE) AS lat, any_value(Longitude::DOUBLE) AS lon
        FROM read_parquet('{raw}/parcel_layer.parquet') GROUP BY 1""")
    num = lambda c: f'coalesce(try_cast(trim("{c}") AS DOUBLE), 0)'
    fips = county.county_fips

    schema.write(con.sql(f"""
        SELECT r.PARCEL AS apn, '{fips}' AS county_fips, a.address, coalesce(a.lat, p.lat) AS lat, coalesce(a.lon, p.lon) AS lon,
               nullif({num('AREA ACRE')}, 0) * 43560 AS lot_sqft, nullif(trim(r.USE), '') AS land_use_code,
               nullif(trim(r.TRA), '') AS tax_rate_area, p.neighborhood
        FROM roll r LEFT JOIN addr a ON a.apn9 = left(r.PARCEL, 9) LEFT JOIN pl p ON p.apn9 = left(r.PARCEL, 9)
        ORDER BY apn""").to_arrow_table(), schema.PARCELS, county.curated("parcels"))

    schema.write(con.sql(f"""
        SELECT PARCEL AS apn, '{fips}' AS county_fips, land AS land_assessed_value, impr AS improvement_assessed_value,
               pp AS other_assessed_value, land + impr + pp AS total_assessed_value, hox AS homeowner_exemption,
               exem - hox AS other_exemption, land + impr + pp - exem AS total_taxable_value
        FROM (SELECT PARCEL, {num('LAND VALUE')} AS land, {num('IMPR VALUE')} AS impr, {num('PERS PROP VALUE')} AS pp,
                     {num('EXEM VALUE')} AS exem,
                     CASE WHEN trim("HOX INDICATOR") = '1' THEN least({HOX}, {num('EXEM VALUE')}) ELSE 0 END AS hox FROM roll)
        ORDER BY apn""").to_arrow_table(), schema.ASSESSMENTS, county.curated("assessments"))

    pos = lambda c: f"nullif({num(c)}, 0)"
    schema.write(con.sql(f"""
        SELECT "PARCEL-NBR" AS apn, '{fips}' AS county_fips, {num('SFRS-SEQ')}::INT AS building_number,
               concat_ws(' ', 'residential', nullif(trim("SFRS-CONST-TYPE"), '')) AS building_type,
               {pos('SFRS-CONST-YEAR')}::INT AS year_built, {pos('SFRS-EFF-YEAR')}::INT AS effective_year,
               {pos('SFRS-SIZE')} AS living_area_sqft, NULL::DOUBLE AS building_sqft,
               {pos('SFRS-NBR-BDRM')} AS bedrooms, {pos('SFRS-NBR-BATH')} AS bathrooms, NULL::INT AS units,
               1 + ({num('SFRS-FLR2-SIZE')} > 0)::INT + ({num('SFRS-FLR3-SIZE')} > 0)::INT AS stories,
               nullif(trim("SFRS-QUALITY"), '0') AS grade, {pos('SFRS-GARG-STALL')} AS garage_spaces,
               {pos('SFRS-GARG-SQF')} AS garage_sqft, {pos('SFRS-TOTAL-ROOM')}::INT AS total_rooms,
               {pos('SFRS-PORT-STALL')} AS carport_spaces, {pos('SFRS-PORT-SQF')} AS carport_sqft,
               nullif({num('SFRS-BAS1-SIZE')} + {num('SFRS-BAS2-SIZE')}, 0) AS total_basement_sqft,
               {num('SFRS-NBR-FIRPLC')}::INT AS fireplaces, trim("SFRS-POOL-TYPE") NOT IN ('', '0') AS pool
        FROM chars WHERE {num('SFRS-SEQ')} > 0 AND "PARCEL-NBR" IN (SELECT PARCEL FROM roll)
        UNION ALL BY NAME
        SELECT "PARCEL-NBR" AS apn, '{fips}' AS county_fips,
               100 + {num('OTHR-SEQ')}::INT AS building_number,    -- other buildings numbered from 101
               concat_ws(' ', 'use', nullif(trim("OTHR-USE"), ''), nullif(trim("OTHR-STRUC-TYPE"), '')) AS building_type,
               {pos('OTHR-CONST-YEAR')}::INT AS year_built, {pos('OTHR-EFF-YEAR')}::INT AS effective_year,
               coalesce({pos('OTHR-GRO-LEASE')}, nullif({num('OTHR-NBR-UNITS')} * {num('OTHR-AVG-SF-UNITS')}, 0)) AS building_sqft,
               {pos('OTHR-NBR-UNITS')}::INT AS units, {pos('OTHR-NBR-STORIES')} AS stories,
               nullif(trim("OTHR-STRUC-QUAL"), '') AS grade
        FROM chars WHERE {num('OTHR-SEQ')} > 0 AND "PARCEL-NBR" IN (SELECT PARCEL FROM roll)
        ORDER BY apn, building_number""").to_arrow_table(), schema.CHARACTERISTICS, county.curated("characteristics"))
