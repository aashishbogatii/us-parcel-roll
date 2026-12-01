# CA / Orange

- **Parcels:** OC Open GIS portal → Parcels (LEGAL_LOTS) as GeoJSON,
  `Landbase.GIS.LEGAL_LOTS_ATTRIBUTES_UPDATE.geojson` (~1.5 GB). Put it in
  `data/inventory/state=CA/county=orange/`. It has APN and address but no lat/lon,
  only polygons; `parcels.py` turns it into `parcels.parquet` (apn, address, lat, lon
  as a point inside each parcel). The scraper loops over that file.
- **Roll data:** OC Assessor assessed-value lookup, one request per parcel, no cookie:
  `https://assessedvalue.ocassessor.gov/query.php?apn=34031102`. Returns land, improvement,
  other improvement, personal property, gross and net value, and one exemption
  (`exemption_type` `"7"` = $7,000 homeowners' exemption). No tax amount.
  Errors come back as HTTP 200 with `"error": true` (`No data found for APN …`).
- **Speed:** ~1.25 s per request; `scrape.concurrency` in `county.yaml` sets the threads.
- **Rate limits:** none seen so far. On 429/503 all threads pause for `Retry-After`
  (5s if none), doubled on each retry, up to 3 retries; after 10 parcels in a row are
  still blocked the run stops. `scrape.delay` slows every thread down.

```
python -m parcelroll parcels CA/orange              # GeoJSON -> parcels.parquet (once)
python -m parcelroll scrape CA/orange --limit 50    # try it small first
python -m parcelroll scrape CA/orange
python -m parcelroll parse  CA/orange
```
