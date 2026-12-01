"""OC legal lots GeoJSON -> parcels.parquet (apn, address, lat, lon)."""

import duckdb


def run(county):
    src = (county.inventory_dir / county.get("parcels.file")).as_posix()
    out = county.inventory_dir / "parcels.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(f"""
        COPY (
            SELECT apn, any_value(address) AS address, any_value(ST_Y(pt)) AS lat, any_value(ST_X(pt)) AS lon
            FROM (
                SELECT replace(AssessmentNo, '-', '') AS apn,
                       CASE WHEN nullif(trim(SiteAddress), '') IS NOT NULL
                             AND upper(trim(SiteAddress)) NOT IN ('SITUS NA', 'NO SITUS')
                            THEN trim(concat_ws(' ', SiteAddress, SiteCityState, nullif(SiteZip5, '00000')))
                       END AS address,
                       ST_PointOnSurface(geom) AS pt          -- a point inside the parcel
                FROM ST_Read('{src}')
                WHERE length(replace(AssessmentNo, '-', '')) = 8
            )
            GROUP BY apn
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    n, with_address = con.execute(f"SELECT count(*), count(address) FROM '{out.as_posix()}'").fetchone()
    print(f"  {n:,} parcels ({with_address:,} with an address) -> {out}")
