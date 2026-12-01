"""County config and parser tests."""

import json
import sqlite3
import zlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parcelroll.config import CURATED_SCHEMA, REPO_ROOT, get_county


@pytest.fixture(autouse=True)
def data_root(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))


def read(path):
    return pq.ParquetFile(path).read().to_pylist()


def test_paths(tmp_path):
    c = get_county("CA/orange")
    assert c.inventory_dir == tmp_path / "inventory" / "state=CA" / "county=orange"           # not by year
    assert c.raw_dir == tmp_path / "raw" / "state=CA" / "county=orange" / "year=2026"
    assert c.curated_file == tmp_path / "curated" / "state=CA" / "county=orange" / "year=2026" / "assessment.parquet"
    assert c.county_fips == "06059" and get_county("CA/orange", year=2027).year == 2027


def test_los_angeles_parser():
    c = get_county("CA/los_angeles")
    row = dict.fromkeys(["SitusFullAddress", "Roll_PersPropValue", "Roll_FixtureValue", "Roll_RealEstateExemp",
                         "Roll_PersPropExemp", "Roll_FixtureExemp"])
    rows = [
        {**row, "AIN": "1", "Roll_Year": "2026", "CENTER_LAT": 34.0, "CENTER_LON": -118.0,
         "Roll_LandValue": 100, "Roll_ImpValue": 50, "Roll_HomeOwnersExemp": 7, "Roll_RealEstateExemp": 3},
        {**row, "AIN": "1", "Roll_Year": "2026", "CENTER_LAT": 0.0, "CENTER_LON": 0.0,      # duplicate
         "Roll_LandValue": 1, "Roll_ImpValue": 1, "Roll_HomeOwnersExemp": 0},
        {**row, "AIN": "2", "Roll_Year": "2025", "CENTER_LAT": 0.0, "CENTER_LON": 0.0,      # other year
         "Roll_LandValue": 1, "Roll_ImpValue": 1, "Roll_HomeOwnersExemp": 0},
    ]
    pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / "raw.parquet")
    c.module("parser").run(c)
    out = read(c.curated_file)
    assert list(out[0]) == CURATED_SCHEMA.names and len(out) == 1
    assert out[0]["apn"] == "1" and out[0]["total_assessed_value"] == 150
    assert out[0]["homeowner_exemption"] == 7 and out[0]["other_exemption"] == 3
    assert out[0]["total_taxable_value"] == 140 and out[0]["total_tax"] is None


def test_orange_parser():
    c = get_county("CA/orange")
    pq.write_table(pa.Table.from_pylist([{"apn": "00103103", "address": "1 MAIN ST", "lat": 33.6, "lon": -117.7}]),
                   c.inventory_dir / "parcels.parquet")
    body = {"error": False, "errorMessage": None, "year": "2026", "data": {   # real response for 00103103
        "apn": "00103103", "land_value": 519242, "improvement": 38318, "other_improvement": 0,
        "personal_property": 0, "gross_value": 557560, "net_value": 550560,
        "exemption_type": "7", "exemption_amount": 7000}}
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    db.execute("INSERT INTO raw VALUES ('00103103', 'ok', ?, '')", (zlib.compress(json.dumps(body).encode()),))
    db.commit()
    db.close()
    c.module("parser").run(c)
    out = read(c.curated_file)[0]
    assert out["address"] == "1 MAIN ST" and out["total_assessed_value"] == 557560
    assert out["homeowner_exemption"] == 7000 and out["other_exemption"] == 0
    assert out["total_taxable_value"] == 550560 and out["total_tax"] is None


def test_template_has_run():
    for name in ("scraper", "parser"):
        assert "def run(county" in (REPO_ROOT / "scrapers" / "_template" / f"{name}.py").read_text()


class FakeOC:
    """Fake OC API; `codes` = HTTP status per request."""

    def __init__(self, codes=(), missing=()):
        self.codes, self.missing, self.requests = list(codes), set(missing), 0

    def session(self, **kw):
        return self

    def get(self, url, params=None, **kw):
        self.requests += 1
        code = self.codes.pop(0) if self.codes else 200
        apn = params["apn"]
        body = ({"error": True, "errorMessage": f"No data found for APN {apn}", "data": None, "year": None}
                if apn in self.missing else {"error": False, "year": "2026", "data": {"apn": apn}})
        return type("R", (), {"status_code": code, "headers": {"Retry-After": "0"}, "json": lambda s: body})()


def orange_with(fake, monkeypatch, n_parcels=30):
    c = get_county("CA/orange")
    pq.write_table(pa.table({"apn": [f"{i:08d}" for i in range(n_parcels)], "address": ["a"] * n_parcels,
                             "lat": [1.0] * n_parcels, "lon": [1.0] * n_parcels}), c.inventory_dir / "parcels.parquet")
    scraper = c.module("scraper")
    monkeypatch.setattr(scraper.requests, "Session", fake.session)
    scraper.run(c)
    db = sqlite3.connect(c.raw_dir / "raw.db")
    return dict(db.execute("SELECT status, COUNT(*) FROM raw GROUP BY status").fetchall())


def test_orange_saves_ok_and_no_data(monkeypatch):
    assert orange_with(FakeOC(missing={"00000003"}), monkeypatch) == {"ok": 29, "no_data": 1}


def test_orange_rate_limit_is_retried(monkeypatch):
    fake = FakeOC(codes=[429, 503])                  # first two requests are rate limited
    assert orange_with(fake, monkeypatch) == {"ok": 30}
    assert fake.requests == 32                       # 30 parcels + 2 retries


def test_orange_stops_when_still_blocked(monkeypatch):
    fake = FakeOC(codes=[429] * 1000)                # never recovers
    assert orange_with(fake, monkeypatch) == {}


def test_sacramento_parcels_and_parser():
    c = get_county("CA/sacramento")
    (c.inventory_dir / "ParcelCentroids.csv").write_text(
        "OBJECTID,GIS APN,PSD APN,X,Y,Longitude,Latitude,APN Dashed,x,y\n"
        "149133,22506210020000,22506210020000,0,0,-121.50852329,38.61776288,225-0621-002,0,0\n"
        "1,00703520130000,00703520130001,0,0,-121.4,38.5,007-0352-013,0,0\n")              # condo unit, no address
    (c.inventory_dir / "Parcels.csv").write_text(
        "OBJECTID,APN,Street Number,Street Name,City,Zip\n1,22506210020000,2055,LAS COCHES WAY,SACRAMENTO,95833\n")
    c.module("parcels").run(c)
    parcels = {p["apn"]: p for p in read(c.inventory_dir / "parcels.parquet")}
    assert parcels["22506210020000"]["address"] == "2055 LAS COCHES WAY SACRAMENTO CA 95833"
    assert parcels["00703520130001"]["address"] is None and parcels["00703520130001"]["lat"] == 38.5

    values = {"ParcelNumber": "22506210020000", "RollYear": "2026", "Land": 53778, "Structure": 161370,   # real response
              "PersonalProperty": 0, "Fixtures": 0, "HomeOwnerExemption": 7000, "OtherExemption": 0, "Total": 208148}
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    db.execute("INSERT INTO raw VALUES ('22506210020000', 'ok', ?, '')", (zlib.compress(json.dumps(values).encode()),))
    db.commit()
    db.close()
    c.module("parser").run(c)
    out = read(c.curated_file)[0]
    assert out["address"] == "2055 LAS COCHES WAY SACRAMENTO CA 95833" and out["lat"] == 38.61776288
    assert out["total_assessed_value"] == 215148 and out["homeowner_exemption"] == 7000
    assert out["total_taxable_value"] == 208148                   # matches the API's "Total"


def test_alameda_parser():
    c = get_county("CA/alameda")
    base = dict.fromkeys(["CLCALand", "CLCAImps", "OTEX"], 0.0)
    rows = [    # real row, duplicate, no roll data
        {**base, "APN": "15-1338-24", "SitusAddress": "1049 61ST ST OAKLAND 94608", "CENTROID_X": -13612305.791959,
         "CENTROID_Y": 4557425.53157304, "Land": 467989.0, "Imps": 1091974.0, "HOEX": 7000.0, "TotalNetValue": 1552963.0},
        {**base, "APN": "15-1338-24", "SitusAddress": "dup", "CENTROID_X": 0.0, "CENTROID_Y": 0.0,
         "Land": 1.0, "Imps": 1.0, "HOEX": 0.0, "TotalNetValue": 2.0},
        {**base, "APN": "519-1659-52", "SitusAddress": None, "CENTROID_X": None, "CENTROID_Y": None,
         "Land": None, "Imps": None, "HOEX": None, "TotalNetValue": None},
    ]
    pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / "raw.parquet")
    c.module("parser").run(c)
    out = read(c.curated_file)
    assert len(out) == 1 and out[0]["apn"] == "15-1338-24" and out[0]["address"] == "1049 61ST ST OAKLAND 94608"
    assert round(out[0]["lat"], 4) == 37.8441 and round(out[0]["lon"], 4) == -122.2814       # from Web Mercator
    assert out[0]["total_assessed_value"] == 1559963 and out[0]["total_taxable_value"] == 1552963
