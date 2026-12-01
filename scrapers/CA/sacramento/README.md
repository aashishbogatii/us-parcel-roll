# CA / Sacramento

**1. Parcel list.** Download both as CSV from Sacramento County GIS into
`data/inventory/state=CA/county=sacramento/`, renamed as below
(download pages listed in `county.yaml`):

| File | Has |
|---|---|
| `ParcelCentroids.csv` | every APN incl. condo units (`PSD APN`, 14 digits) with `Latitude`, `Longitude` |
| `Parcels.csv` | `APN` with the situs address (`Street Number`, `Street Name`, `City`, `Zip`) |

```
python -m parcelroll parcels CA/sacramento     # -> parcels.parquet: apn, address, lat, lon
```

**2. Roll values.** Assessor parcel viewer API, one request per APN, no cookie:
`https://assessorparcelviewer.saccounty.gov/GISWebService/api/gisapps/parcels/22506210020000/assessmentvaluescurrentyear`
→ land, structure, personal property, fixtures, homeowner and other exemption, roll year.
`Total` in the response is the net value after exemptions. No tax amount.

- The county firewall rejects curl_cffi's Chrome imitation ("Request Rejected", HTTP 200);
  plain `requests` works.
- An unknown APN comes back with `"ParcelNumber": null`.

```
python -m parcelroll scrape CA/sacramento --limit 50    # try it small first
python -m parcelroll scrape CA/sacramento
python -m parcelroll parse  CA/sacramento
```
