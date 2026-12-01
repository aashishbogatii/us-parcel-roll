# us-parcel-roll

Property assessment rolls for every parcel, county by county: land, improvements,
exemptions, taxable value and tax, with location, in one common format and on a map.

## Counties

| County | Source | Parcels | Notes |
|---|---|---|---|
| CA / Los Angeles | Assessor ArcGIS parcel layer (bulk) | 2.37M | no tax amount |
| CA / Orange | Assessor value lookup, one request per parcel | 968k | parcel list from the OC legal lots GeoJSON; no tax amount |
| CA / Sacramento | Assessor parcel viewer API, one request per parcel | 508k | parcel list from two county GIS CSVs; no tax amount |
| CA / Alameda | Assessor ArcGIS parcel layer (bulk) | 470k | no tax amount |

Roll year 2026 (California bills for 2026-27).

## Setup

Python 3.12, from this folder:

```
py -3.12 -m venv .venv
.venv\Scripts\activate          # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # county secrets if any, optional DATA_ROOT
```

## Run a county

```
python -m parcelroll parcels CA/sacramento    # parcel list, for counties with a parcels.py
python -m parcelroll scrape  CA/sacramento    # -> data/raw/        (--limit 50 to try it small)
python -m parcelroll parse   CA/sacramento    # -> data/curated/
```

`scrape` is resumable: stop it any time and run it again to continue.
County-specific steps (downloads, quirks) are in `scrapers/<ST>/<county>/README.md`.

## Map

```
python web/server.py            # http://localhost:8000
```

Zoom in to see parcels; click one for its values. Search by APN or address.

## Data

```
data/
├── inventory/state=CA/county=orange/              parcel files + parcels.parquet (apn, address, lat, lon)
├── raw/state=CA/county=orange/year=2026/          what was scraped, unchanged: raw.db or raw.parquet
└── curated/state=CA/county=orange/year=2026/      assessment.parquet, sorted by location
```

`assessment.parquet` has the same columns for every county (`CURATED_SCHEMA` in `parcelroll/config.py`):

| Column | |
|---|---|
| `apn`, `county_fips`, `address`, `lat`, `lon` | parcel |
| `land_value`, `improvement_value`, `other_value` | assessed values |
| `total_assessed_value` | land + improvement + other, before exemptions |
| `market_value` | where published (not in CA) |
| `homeowner_exemption`, `other_exemption` | exemptions |
| `total_taxable_value` | total assessed − exemptions |
| `total_tax` | where published |

Empty means the county doesn't publish it.

## Project layout

```
parcelroll/
  config.py        county.yaml, .env secrets, data paths, CURATED_SCHEMA
  cli.py           python -m parcelroll parcels|scrape|parse
scrapers/<ST>/<county>/
  county.yaml      FIPS, roll year, source URLs, settings
  parcels.py       optional: parcel downloads -> parcels.parquet
  scraper.py       run(county, limit): fetch -> data/raw/
  parser.py        run(county): data/raw/ -> data/curated/assessment.parquet
  README.md        sources and quirks
scrapers/_template/  copy to add a county
web/               map server + page
tests/
```

## Add a county

1. `cp -r scrapers/_template scrapers/<ST>/<county_slug>` and fill in `county.yaml`.
2. Look for a bulk source first (an ArcGIS layer or roll download with values); scrape per parcel only if there isn't one.
3. `parcels.py` if the parcel downloads need work (joining files, polygons to points).
4. `scraper.py`: save exactly what the source returns into `county.raw_dir`.
5. `parser.py`: write `county.curated_file` with `CURATED_SCHEMA`.
6. Add a test with a real record in `tests/test_counties.py`, and a `README.md` with the download links.

Per-parcel scrapers should back off on 429/503 (see `scrapers/CA/orange/scraper.py`).

## Tests

```
python -m pytest -q tests
```
