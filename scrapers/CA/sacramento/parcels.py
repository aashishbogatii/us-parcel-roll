"""Sacramento ParcelCentroids.csv + Parcels.csv -> parcels.parquet."""

import duckdb


def run(county):
    folder = county.inventory_dir
    centroids = (folder / county.get("parcels.centroids")).as_posix()
    parcels = (folder / county.get("parcels.addresses")).as_posix()
    out = folder / "parcels.parquet"
    duckdb.execute(f"""
        COPY (
            SELECT c."PSD APN" AS apn,
                   nullif(trim(concat_ws(' ', p."Street Number", p."Street Name", p.City,
                                         CASE WHEN p."Street Name" IS NOT NULL THEN 'CA' END, p.Zip)), '') AS address,
                   CAST(c.Latitude AS DOUBLE) AS lat,
                   CAST(c.Longitude AS DOUBLE) AS lon
            FROM read_csv('{centroids}', all_varchar=true) c
            LEFT JOIN (SELECT * FROM read_csv('{parcels}', all_varchar=true)
                       QUALIFY row_number() OVER (PARTITION BY APN) = 1) p ON p.APN = c."PSD APN"
            WHERE c."PSD APN" IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY c."PSD APN") = 1
            ORDER BY apn
        ) TO '{out.as_posix()}' (FORMAT parquet)
    """)
    n, with_address = duckdb.execute(f"SELECT count(*), count(address) FROM '{out.as_posix()}'").fetchone()
    print(f"  {n:,} parcels ({with_address:,} with an address) -> {out}")
