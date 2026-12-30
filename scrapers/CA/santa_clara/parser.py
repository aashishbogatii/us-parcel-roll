"""Santa Clara Assessor roll layer (raw.parquet) + county parcel layer -> curated parcels, assessments."""

import duckdb

from parcelroll import schema

APN = "length(trim(APN)) = 8"    # roll rows without a real APN are roads, common areas, open space


def run(county):
    fips = county.county_fips
    con = duckdb.connect()
    path = lambda p: f"read_parquet('{p.as_posix()}', hive_partitioning = false)"
    values = ", ".join(f"coalesce({c}, 0) AS {c}" for c in ("LAND", "IMPROV", "STRUCTURE", "FIXED_EQ", "PERS_PROP", "HO_EX_VAL", "EXVAL_2"))
    con.execute(f"""CREATE VIEW roll AS
                    SELECT * REPLACE ({values}) FROM {path(county.raw_dir / "raw.parquet")} WHERE {APN}
                    QUALIFY row_number() OVER (PARTITION BY APN ORDER BY LAND + IMPROV + STRUCTURE + FIXED_EQ + PERS_PROP DESC) = 1""")
    con.execute(f"CREATE VIEW inv AS SELECT * FROM {path(county.inventory_dir / 'parcels.parquet')}")
    con.execute(f"""CREATE VIEW gis AS SELECT APN, any_value(TAX_RATE_AREA) AS tra
                    FROM {path(county.inventory_dir / 'arcgis_parcels.parquet')} GROUP BY APN""")
    word = lambda c: f"nullif(trim({c}), '')"
    situs = f"""CASE WHEN r.HOUSE_NUM > 0 THEN concat_ws(' ', r.HOUSE_NUM || coalesce({word('r.HOUSE_SUFF')}, ''),
                {word('r.ST_DIR')}, {word('r.ST_NAME')}, {word('r.ST_TYP')}, {word('r.UNIT_NUM')}, {word('r.CITY')}, 'CA',
                {word('r.SITUS_ZIP')}) END"""
    schema.write(con.sql(f"""
        SELECT coalesce(r.APN, i.apn) AS apn, '{fips}' AS county_fips,
               coalesce({situs}, i.address) AS address, i.lat, i.lon,    -- Assessor situs first, county GIS address after
               coalesce(r.TRA, g.tra)::VARCHAR AS tax_rate_area
        FROM roll r FULL JOIN inv i ON i.apn = r.APN LEFT JOIN gis g ON g.APN = coalesce(r.APN, i.apn)
        ORDER BY apn""").to_arrow_table(), schema.PARCELS, county.curated("parcels"))
    schema.write(con.sql(f"""
        SELECT APN AS apn, '{fips}' AS county_fips, LAND AS land_assessed_value,
               IMPROV + STRUCTURE AS improvement_assessed_value, FIXED_EQ + PERS_PROP AS other_assessed_value,
               LAND + IMPROV + STRUCTURE + FIXED_EQ + PERS_PROP AS total_assessed_value,
               HO_EX_VAL AS homeowner_exemption, EXVAL_2 AS other_exemption,
               greatest(LAND + IMPROV + STRUCTURE + FIXED_EQ + PERS_PROP - HO_EX_VAL - EXVAL_2, 0) AS total_taxable_value
        FROM roll ORDER BY apn""").to_arrow_table(), schema.ASSESSMENTS, county.curated("assessments"))
