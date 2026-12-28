"""Sacramento ParcelCentroids.csv -> parcels.parquet (APN list only; everything else comes from the API)."""

import duckdb


def run(county):
    folder = county.inventory_dir
    centroids = (folder / county.get("parcels.centroids")).as_posix()
    out = folder / "parcels.parquet"
    con = duckdb.connect()
    con.execute(f"""
        COPY (SELECT DISTINCT "PSD APN" AS apn FROM read_csv('{centroids}', all_varchar=true)
              WHERE "PSD APN" IS NOT NULL ORDER BY apn)
        TO '{out.as_posix()}' (FORMAT parquet)
    """)
    n = con.execute(f"SELECT count(*) FROM '{out.as_posix()}'").fetchone()[0]
    print(f"  {n:,} parcels -> {out}")
