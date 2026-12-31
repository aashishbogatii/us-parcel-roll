"""python -m parcelroll <parcels|scrape|parse|all|profile|declare> ST/county [--year Y] [--limit N]
python -m parcelroll stm

all = parcels (if the county has a parcels.py), scrape, parse. profile = fields.parquet and manifest.json only;
declare = print an stm.yaml skeleton from the current curated files; stm = write stm.xlsx for all counties."""

import argparse

import duckdb

from parcelroll import manifest, profile, schema, yearcheck
from parcelroll.config import get_county, load_env


def main(argv=None):
    load_env()
    ap = argparse.ArgumentParser(prog="parcelroll", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["parcels", "scrape", "parse", "all", "profile", "declare", "stm"])
    ap.add_argument("county", nargs="?", help="e.g. CA/orange")
    ap.add_argument("--year", type=int, help="roll year (default: county.yaml)")
    ap.add_argument("--limit", type=int, help="scrape only this many (for a quick test)")
    args = ap.parse_args(argv)
    if args.command == "stm":
        from parcelroll import stm    # needs openpyxl
        return stm.write()
    if not args.county:
        ap.error("county is required")

    county = get_county(args.county, args.year)
    if args.command == "declare":
        return profile.declare(county)
    if args.command == "profile":
        return check(county)
    print(f"== {args.command} {county.id} year={county.year}")
    steps = ["parcels", "scrape", "parse"] if args.command == "all" else [args.command]
    folder = county.root / "scrapers" / county.state / county.county
    if args.command == "all" and not (folder / "parcels.py").exists():
        steps.remove("parcels")
    for step in steps:
        if len(steps) > 1:
            print(f"-- {step}")
        if step == "parcels":
            county.module("parcels").run(county)
        elif step == "scrape":
            county.module("scraper").run(county, limit=args.limit)
        else:
            parse(county)


def parse(county):
    county.module("parser").run(county)
    if county.curated("parcels").exists():    # the only curated file with lat / lon
        copy_parcel_columns(county)
        sort_by_location(county.curated("parcels"))
    if county.get("year_check"):
        yearcheck.run(county)
    check(county)


def copy_parcel_columns(county):
    """Fill apn_source (default: apn) in parcels, then copy apn_source and address from parcels into the other files."""
    con, parcels = duckdb.connect(), county.curated("parcels")
    read = lambda path: f"read_parquet('{path.as_posix()}', hive_partitioning=false)"
    schema.write(con.sql(f"SELECT * REPLACE (coalesce(apn_source, apn) AS apn_source) FROM {read(parcels)}").to_arrow_table(),
                 schema.PARCELS, parcels)
    targets = {"assessments": schema.ASSESSMENTS, "characteristics": schema.CHARACTERISTICS, "sales": schema.SALES}
    for path in sorted(county.folder("curated").glob("*.parquet")):
        target = targets.get("assessments" if path.stem.startswith("assessments") else path.stem)
        if target is None:
            continue
        table = con.sql(f"""
            SELECT f.* EXCLUDE (_row) REPLACE (coalesce(p.apn_source, f.apn) AS apn_source, p.address AS address)
            FROM (SELECT *, row_number() OVER () AS _row FROM {read(path)}) f
            LEFT JOIN (SELECT apn, apn_source, address FROM {read(parcels)}) p USING (apn)
            ORDER BY f._row""").to_arrow_table()
        schema.write(table, target, path)


def check(county):
    """Write fields.parquet and manifest.json for the county's curated files."""
    return manifest.run(county, profile.run(county))


def sort_by_location(path):
    """Sort a parquet file by lat, lon."""
    tmp = path.with_suffix(".tmp")
    duckdb.execute(f"COPY (SELECT * FROM read_parquet('{path.as_posix()}', hive_partitioning=false) ORDER BY lat, lon) "
                   f"TO '{tmp.as_posix()}' (FORMAT parquet, ROW_GROUP_SIZE 20000)")
    tmp.replace(path)
    print(f"  sorted by location -> {path}")


if __name__ == "__main__":
    main()
