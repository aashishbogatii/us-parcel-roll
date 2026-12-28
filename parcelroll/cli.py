"""python -m parcelroll <parcels|scrape|parse|all> ST/county [--year Y] [--limit N]

all = parcels (if the county has a parcels.py), scrape, parse."""

import argparse

import duckdb

from parcelroll.config import get_county, load_env


def main(argv=None):
    load_env()
    ap = argparse.ArgumentParser(prog="parcelroll", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["parcels", "scrape", "parse", "all"])
    ap.add_argument("county", help="e.g. CA/orange")
    ap.add_argument("--year", type=int, help="roll year (default: county.yaml)")
    ap.add_argument("--limit", type=int, help="scrape only this many (for a quick test)")
    args = ap.parse_args(argv)

    county = get_county(args.county, args.year)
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
    for path in (county.curated_file, county.curated("parcels")):    # whichever the county writes
        if path.exists():
            sort_by_location(path)


def sort_by_location(path):
    """Sort a parquet file by lat, lon."""
    tmp = path.with_suffix(".tmp")
    duckdb.execute(f"COPY (SELECT * FROM read_parquet('{path.as_posix()}', hive_partitioning=false) ORDER BY lat, lon) "
                   f"TO '{tmp.as_posix()}' (FORMAT parquet, ROW_GROUP_SIZE 20000)")
    tmp.replace(path)
    print(f"  sorted by location -> {path}")


if __name__ == "__main__":
    main()
