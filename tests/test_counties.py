"""County config and parser tests."""

import json
import sqlite3
import zlib
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parcelroll import scrape
from parcelroll.config import CURATED_SCHEMA, REPO_ROOT, get_county


@pytest.fixture(autouse=True)
def data_root(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("NTFY_TOPIC", "")


@pytest.fixture
def sent(monkeypatch):
    """Notifications as (title, priority) instead of posting them."""
    from parcelroll import notify
    out = []
    monkeypatch.setattr(notify, "send", lambda title, message, priority="default": out.append((title, priority)))
    return out


stm = lambda **files: {name: {"rows": "", "fields": {col: {"source": "x"} for col in cols}} for name, cols in files.items()}

def read(path):
    return pq.ParquetFile(path).read().to_pylist()


def test_paths(tmp_path):
    c = get_county("CA/orange")
    assert c.inventory_dir == tmp_path / "inventory" / "CA" / "orange"           # not by year
    assert c.raw_dir == tmp_path / "raw" / "CA" / "orange" / "2026"
    assert c.curated_file == tmp_path / "curated" / "CA" / "orange" / "2026" / "assessments.parquet"
    assert c.county_fips == "06059" and get_county("CA/orange", year=2027).year == 2027


def test_los_angeles_parser():
    """ArcGIS values -> assessments; portal detail and ownership -> parcels, characteristics, sales."""
    c = get_county("CA/los_angeles")
    row = dict.fromkeys(["SitusFullAddress", "Roll_PersPropValue", "Roll_FixtureValue", "Roll_RealEstateExemp",
                         "Roll_PersPropExemp", "Roll_FixtureExemp"])
    pq.write_table(pa.Table.from_pylist([
        {**row, "AIN": "1", "Roll_Year": "2026", "SitusFullAddress": "1 MAIN ST", "CENTER_LAT": 34.0, "CENTER_LON": -118.0,
         "Roll_LandValue": 100, "Roll_ImpValue": 50, "Roll_HomeOwnersExemp": 7, "Roll_RealEstateExemp": 3},
        {**row, "AIN": "1", "Roll_Year": "2026", "CENTER_LAT": 0.0, "CENTER_LON": 0.0,      # duplicate
         "Roll_LandValue": 1, "Roll_ImpValue": 1, "Roll_HomeOwnersExemp": 0},
        {**row, "AIN": "2", "Roll_Year": "2025", "CENTER_LAT": 0.0, "CENTER_LON": 0.0,      # other year
         "Roll_LandValue": 1, "Roll_ImpValue": 1, "Roll_HomeOwnersExemp": 0},
    ]), c.raw_dir / "raw.parquet")
    sub = lambda n, kind, design, sqft, beds: {"SubPartNumber": n, "DesignType1stDigit": kind, "DesignType2ndDigit": design,
        "QualityClass": "D75D ", "NumOfUnits": "1" if beds != "0" else "0", "YearBuilt": "1972", "EffectiveYear": "1975",
        "SqftMain": sqft, "NumOfBeds": beds, "NumOfBaths": beds}
    body = {"detail": {"Parcel": {"UsableSqftLot": 8960, "SqftLot": 9051, "UseCode": "0100", "UseType": "Single Family Residence",
                                  "ZoningPDB": "LARE9", "TaxRateArea": "00016", "Cluster": "02121", "SubParts": [
                                      sub("0102", "Residential", "Single Family Residence", "1520", "3"),
                                      sub("0202", "Commercial", "Office Building", "900", "0")]}},
            "ownership": {"Parcel_OwnershipHistory": [
                {"RecordingDate": "05/18/1998", "DocumentNumber": "0828662", "DTTSalePrice": "232002", "NumberOfParcels": "1",
                 "DocumentTypeDesc": "Sale for Consideration - Full DTT   "},
                {"RecordingDate": "01/11/2021", "DocumentNumber": "0043979", "DTTSalePrice": "9", "NumberOfParcels": "1",
                 "DocumentTypeDesc": "File Correction"}]}}
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    db.execute("INSERT INTO raw VALUES ('1', 'ok', ?, '')", (zlib.compress(json.dumps(body).encode()),))
    db.commit()
    c.module("parser").run(c)

    a = read(c.curated("assessments"))
    assert len(a) == 1 and a[0]["total_assessed_value"] == 150 and a[0]["homeowner_exemption"] == 7
    assert a[0]["other_exemption"] == 3 and a[0]["total_taxable_value"] == 140
    p = read(c.curated("parcels"))[0]
    assert (p["address"], p["lat"], p["lot_sqft"], p["zoning"], p["land_use"]) == ("1 MAIN ST", 34.0, 8960, "LARE9", "Single Family Residence")
    home, office = read(c.curated("characteristics"))
    assert (home["building_number"], home["living_area_sqft"], home["building_sqft"], home["bedrooms"], home["year_built"]) == (1, 1520, None, 3, 1972)
    assert (office["building_number"], office["living_area_sqft"], office["building_sqft"], office["bedrooms"], office["units"]) == (2, None, 900, None, None)
    assert home["grade"] == "D75D" and office["building_type"] == "Office Building"
    sold = read(c.curated("sales"))
    assert str(sold[0]["sale_date"]) == "1998-05-18" and sold[0]["sale_price"] == 232002 and sold[0]["document_number"] == "19980828662"
    assert sold[1]["sale_price"] is None and sold[0]["deed_type"] == "Sale for Consideration - Full DTT"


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
    assert read(c.curated("parcels"))[0]["address"] == "1 MAIN ST"
    out = read(c.curated("assessments"))[0]
    assert out["total_assessed_value"] == 557560
    assert out["homeowner_exemption"] == 7000 and out["other_exemption"] == 0
    assert out["total_taxable_value"] == 550560


def test_template_has_run():
    for name in ("scraper", "parser"):
        assert "def run(county" in (REPO_ROOT / "scrapers" / "_template" / f"{name}.py").read_text()


class FakeOC:
    """Fake OC API; `codes` = HTTP status per request."""

    def __init__(self, codes=(), missing=()):
        self.codes, self.missing, self.requests, self.headers = list(codes), set(missing), 0, {}

    def session(self, **kw):
        return self

    def get(self, url, params=None, **kw):
        self.requests += 1
        code = self.codes.pop(0) if self.codes else 200
        apn = params["apn"]
        body = ({"error": True, "errorMessage": f"No data found for APN {apn}", "data": None, "year": None}
                if apn in self.missing else {"error": False, "year": "2026", "data": {"apn": apn}})
        return type("R", (), {"status_code": code, "text": json.dumps(body), "json": lambda s: body})()


def orange_with(fake, monkeypatch, n_parcels=30, **scrape_cfg):
    c = get_county("CA/orange")
    c.cfg["scrape"].update(scrape_cfg)
    pq.write_table(pa.table({"apn": [f"{i:08d}" for i in range(n_parcels)], "address": ["a"] * n_parcels,
                             "lat": [1.0] * n_parcels, "lon": [1.0] * n_parcels}), c.inventory_dir / "parcels.parquet")
    scraper = c.module("scraper")
    monkeypatch.setattr(scraper.requests, "Session", fake.session)
    monkeypatch.setattr(scrape, "PAUSE", 0)
    scraper.run(c)
    db = sqlite3.connect(c.raw_dir / "raw.db")
    return dict(db.execute("SELECT status, COUNT(*) FROM raw GROUP BY status").fetchall())


def test_orange_saves_ok_and_no_data(monkeypatch):
    assert orange_with(FakeOC(missing={"00000003"}), monkeypatch) == {"ok": 29, "no_data": 1}


def test_orange_rate_limit_is_retried(monkeypatch):
    fake = FakeOC(codes=[429, 503])                  # first two requests are rate limited
    assert orange_with(fake, monkeypatch) == {"ok": 30}
    assert fake.requests == 32                       # 30 parcels + 2 retried at the end


def test_orange_still_blocked_stays_error(monkeypatch, capsys):
    fake = FakeOC(codes=[429] * 1000)                # never recovers within max_block_minutes
    saved = orange_with(fake, monkeypatch, max_block_minutes=0)
    assert "ok" not in saved and saved.get("error", 0) < 30    # untried parcels stay unsaved for the next run
    assert "still blocked after 0 min; stopping" in capsys.readouterr().out and fake.requests < 1000


def test_sacramento_parcels_and_parser():
    c = get_county("CA/sacramento")
    (c.inventory_dir / "ParcelCentroids.csv").write_text(
        "OBJECTID,GIS APN,PSD APN,X,Y,Longitude,Latitude,APN Dashed,x,y\n"
        "149133,22506210020000,22506210020000,0,0,-121.50852329,38.61776288,225-0621-002,0,0\n"
        "1,00703520130000,00703520130001,0,0,-121.4,38.5,007-0352-013,0,0\n")
    c.module("parcels").run(c)
    assert [p["apn"] for p in read(c.inventory_dir / "parcels.parquet")] == ["00703520130001", "22506210020000"]

    body = {"values": {"ParcelNumber": "22506210020000", "RollYear": "2026", "Land": 53778, "Structure": 161370,   # real response
                       "PersonalProperty": 0, "Fixtures": 0, "HomeOwnerExemption": 7000, "OtherExemption": 0, "Total": 208148},
            "chars": {"resChars": {"GARAGE_AREA": "273", "PARKING_SPACES": "1", "POOL_YN": "0", "CARPORT_AREA": "240", "BuildingCharacteristics": [
                {"HOME_INSTANCE": "1", "TYPE_OF_HOME": "Primary", "TOTAL_LIVING_SQ_FT": "1102", "BEDROOM_COUNT": "3",
                 "TOTAL_BATH_COUNT": "1.5", "YEAR_BUILT": "1960", "EFFECTIVE_YEAR_BUILT": "1960", "FINISHED_BASEMENT_AREA": "0",
                 "FLOOR_LEVEL": "2"}]},
                      "commChars": None},
            "parcel": {"SitusAddress1": "3609 BAINBRIDGE DR", "SitusAddress2": "NORTH HIGHLANDS, CA 95660", "LotSize": 6098.0,
                       "LandUseCode": "A1A00A", "TaxRateAreaCode": "59022", "NeighborhoodCode": "H9250",
                       "DocumentDate": "2024-08-26T00:00:00", "DocumentBook": "20240826", "DocumentPage": "1120",
                       "DocumentTypeDescription": "GRANT DEED/CORP. DEED/GIFT DEED/JNT TEN DEED",
                       "Geometry": {"centroid": {"X": -121.38196, "Y": 38.69814}}},
            "zones": [{"ZoningCode": "RD-5"}]}
    comm = {**body, "values": {**body["values"], "ParcelNumber": "00703520130001"}, "parcel": {},
            "chars": {"resChars": None, "commChars": {"BUILDING_SF": "1095507", "YEAR_BUILT_COMM": "2015",
                                                      "NUMBER_OF_STORIES_COMM": "7", "QUALITY_CLASS": "GoodA"}}, "zones": []}
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    for apn, b in (("22506210020000", body), ("00703520130001", comm)):
        db.execute("INSERT INTO raw VALUES (?, 'ok', ?, '')", (apn, zlib.compress(json.dumps(b).encode())))
    db.commit()
    db.close()
    c.module("parser").run(c)
    a = {r["apn"]: r for r in read(c.curated("assessments"))}["22506210020000"]
    assert a["total_assessed_value"] == 215148 and a["homeowner_exemption"] == 7000 and a["total_taxable_value"] == 208148
    p = {r["apn"]: r for r in read(c.curated("parcels"))}["22506210020000"]
    assert p["address"] == "3609 BAINBRIDGE DR, NORTH HIGHLANDS, CA 95660" and p["lat"] == 38.69814
    assert (p["zoning"], p["land_use_code"], p["tax_rate_area"], p["neighborhood"], p["lot_sqft"]) == ("RD-5", "A1A00A", "59022", "H9250", 6098)
    chars = {r["apn"]: r for r in read(c.curated("characteristics"))}
    h, b = chars["22506210020000"], chars["00703520130001"]
    assert (h["living_area_sqft"], h["bathrooms"], h["year_built"], h["garage_sqft"], h["pool"]) == (1102, 1.5, 1960, 273, False)
    assert (h["stories"], h["carport_sqft"]) == (2, 240)
    assert (b["building_sqft"], b["stories"], b["grade"], b["living_area_sqft"]) == (1095507, 7, "GoodA", None)
    assert not c.curated("sales").exists()    # deeds have no price


def test_alameda_parser():
    c = get_county("CA/alameda")
    base = {**dict.fromkeys(["CLCALand", "CLCAImps", "OTEX"], 0.0), "UseCode": "1100", "TRAPrimary": "17001"}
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
    p, a = read(c.curated("parcels")), read(c.curated("assessments"))
    assert len(p) == len(a) == 1 and p[0]["apn"] == a[0]["apn"] == "015133802400" and p[0]["address"] == "1049 61ST ST OAKLAND 94608"
    from scrapers.CA.alameda.parser import apn
    assert (apn("87-9-39"), apn("87-93-9"), apn("483-10-12-1"), apn("99A-2610-43")) == (
        "087000903900", "087009300900", "483001001201", "99A261004300")
    assert round(p[0]["lat"], 4) == 37.8441 and round(p[0]["lon"], 4) == -122.2814       # from Web Mercator
    assert p[0]["land_use_code"] == "1100" and p[0]["tax_rate_area"] == "17001"
    assert a[0]["total_assessed_value"] == 1559963 and a[0]["total_taxable_value"] == 1552963


def test_san_diego_parser():
    c = get_county("CA/san_diego")
    base = {**dict.fromkeys(["situs_fraction", "situs_pre_dir", "situs_post_dir"], ""),
            **dict.fromkeys(["usable_sq_feet", "acreage", "nucleus_use_cd", "nucleus_zone_cd", "tranum", "year_effective",
                             "total_lvg_area", "bedrooms", "baths", "unitqty", "qual_class_shape", "garage_stalls", "carport_stalls", "pool",
                             "docdate", "docnmbr", "doctype"])}
    empty = dict.fromkeys(["situs_street", "situs_suffix", "situs_suite", "situs_community", "situs_zip"], "")
    rows = [    # real row, duplicate, disabled veteran, no value
        {**base, "apn": "4982603900", "situs_address": 1640, "situs_street": "CHASE", "situs_suffix": "LN",
         "situs_suite": "B", "situs_community": "EL CAJON", "situs_zip": "92020-8306", "x_coord": 6350492.6689,
         "y_coord": 1860788.52469136, "asr_land": 49921, "asr_impr": 103755, "asr_total": 153676, "ownerocc": "Y",
         "usable_sq_feet": "08500", "nucleus_use_cd": "110", "nucleus_zone_cd": "10", "tranum": "11001", "year_effective": "03",
         "total_lvg_area": 1868, "bedrooms": "004", "baths": "025", "unitqty": 1, "qual_class_shape": "D070 ",
         "garage_stalls": "002", "carport_stalls": "001", "pool": "Y", "docdate": "031424", "docnmbr": "065024", "doctype": "1"},
        {**base, **empty, "apn": "4982603900", "situs_address": 0, "x_coord": 0.0, "y_coord": 0.0,
         "asr_land": 1, "asr_impr": 1, "asr_total": 2, "ownerocc": None},
        {**base, **empty, "apn": "2356111900", "situs_address": 0, "x_coord": 6350492.0, "y_coord": 1860788.0,
         "asr_land": 189635, "asr_impr": 728832, "asr_total": 918467, "ownerocc": "Y"},
        {**base, **empty, "apn": "4507902200", "situs_address": 0, "x_coord": 6350492.0, "y_coord": 1860788.0,
         "asr_land": 0, "asr_impr": 0, "asr_total": 0, "ownerocc": None},
    ]
    pq.write_table(pa.Table.from_pylist(rows), c.inventory_dir / "arcgis_parcels.parquet")
    c.module("parcels").parcel_list(c)
    assert c.module("scraper").parcel_list(c) == ["2356111900", "4982603900"]    # 4507902200 has no value
    roll = lambda apn, land, impr, ex, net: {"Parcel_number": apn, "Assessment_year": "2026", "Land_Value": land,
                                             "Improvements_Value": impr, "Fixtures_value": 0, "Personal_property_value": 0,
                                             "Total_assessed_value": land + impr, "Total_exemptions_value": ex,
                                             "Net_taxable_value": net}
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    for v in [roll("4982603900", 49921, 103755, 7000, 146676), roll("2356111900", 189635, 728832, 180671, 737796)]:
        db.execute("INSERT INTO raw VALUES (?, 'ok', ?, '')", (v["Parcel_number"], zlib.compress(json.dumps(v).encode())))
    db.commit()
    db.close()
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}["4982603900"]
    assert p["address"] == "1640 CHASE LN B EL CAJON CA 92020"
    assert round(p["lat"], 3) == 32.770 and round(p["lon"], 3) == -116.937    # from State Plane feet
    assert (p["lot_sqft"], p["land_use_code"], p["zoning"], p["tax_rate_area"]) == (8500, "110", "10", "11001")
    h = read(c.curated("characteristics"))
    assert len(h) == 1 and (h[0]["effective_year"], h[0]["living_area_sqft"], h[0]["bedrooms"], h[0]["bathrooms"]) == (2003, 1868, 4, 2.5)
    assert (h[0]["garage_spaces"], h[0]["pool"], h[0]["grade"], h[0]["year_built"]) == (2, True, "D070", None)
    assert h[0]["carport_spaces"] == 1
    assert not c.curated("sales").exists()    # deeds have no price
    out = {r["apn"]: r for r in read(c.curated("assessments"))}
    a, vet, none = out["4982603900"], out["2356111900"], out["4507902200"]
    assert len(out) == 3 and a["total_assessed_value"] == 153676 and a["other_assessed_value"] == 0
    assert a["homeowner_exemption"] == 7000 and a["other_exemption"] == 0 and a["total_taxable_value"] == 146676
    assert vet["homeowner_exemption"] == 0 and vet["other_exemption"] == 180671 and vet["total_taxable_value"] == 737796
    assert none["total_assessed_value"] == 0 and none["homeowner_exemption"] is None


def test_riverside_parser():
    c = get_county("CA/riverside")
    square = json.dumps({"type": "Polygon", "coordinates": [[[-117.2, 33.8], [-117.1, 33.8], [-117.1, 33.9], [-117.2, 33.9], [-117.2, 33.8]]]})
    blank = {**dict.fromkeys(["STREET_PREDIRECTION", "STREET_TYPE", "STREET_SUFFIX", "UNIT_NUMBER"], ""),
             "CLASS_CODE": "Single Family Dwelling", "ACREAGE": 0.23}
    parcels = [    # real situs, duplicate without geometry
        {**blank, "APN": "320233005", "STREET_NUMBER": 569, "STREET_NAME": "CAMINO LOS GALLOS", "CITY": "PERRIS", "ZIP_CODE": "92571", "geometry": square},
        {**blank, "APN": "320233005", "STREET_NUMBER": None, "STREET_NAME": "", "CITY": "", "ZIP_CODE": "", "geometry": None},
    ]
    condos = [{**blank, "APN": "673131025", "STREET_NUMBER": 34040, "STREET_NAME": "DATE PALM", "STREET_TYPE": "DR",
               "CITY": "CATHEDRAL CITY", "ZIP_CODE": "92234", "geometry": square}]
    for name, rows in [("parcels_crest", parcels), ("condos_crest", condos)]:
        pq.write_table(pa.Table.from_pylist(rows), c.inventory_dir / f"{name}.parquet")
    c.module("parcels").parcel_list(c)
    assert c.module("scraper").parcel_list(c) == ["320233005", "673131025"]
    detail = lambda kind, name, part, now, before: {"ValueTypeClassDescr": kind, "ValueTypeDescr": name,
                                                    "Attribute1Formatted": part, "810569804": now, "810111656": before}
    tenant = lambda part, value: {"ValueTypeClassDescr": "Assessed" if part else "Taxable", "ValueTypeDescr": "Roll Value" if part else
                                  "Net Taxable Value", "Attribute1Formatted": part, "811410525": value}
    history = {    # 111192003: tenant's business account (with tenant structures), 2026 annual, 2025 annual; double spaces as sent
        "records": [{"asmtid": 811410525, "taxyear": 2026, "eventtype": "Annual", "asmttype": "Original "},
                    {"asmtid": 810569804, "taxyear": 2026, "eventtype": "Annual", "asmttype": "Original "},
                    {"asmtid": 810111656, "taxyear": 2025, "eventtype": "Annual", "asmttype": "Original "}],
        "detail": [tenant("Personal  Property", 74662), tenant("Structures", 13775), tenant("", 88437),
                   detail("Assessed", "Roll Value", "Land", 65512, 64228),
                   detail("Assessed", "Roll Value", "Structures", 110111, 107952),
                   detail("Exemption", "Homeowners  Exemption", "", 7000, 7000),
                   detail("Taxable", "Net Taxable Value", "", 167623, 164180)]}    # 1,000 exemption not listed
    kept = c.module("scraper").roll_year(history, 2026)
    assert [r["taxyear"] for r in kept["records"]] == [2026, 2026] and "810111656" not in kept["detail"][3]
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    db.execute("INSERT INTO raw VALUES ('320233005', 'ok', ?, '')", (zlib.compress(json.dumps(kept).encode()),))
    db.execute("INSERT INTO raw VALUES ('673131025', 'no_data', NULL, '')")
    db.commit()
    db.close()
    pq.write_table(pa.Table.from_pylist([    # real layer 80 row for 102113008, moved to 320233005
        {"PIN": "320233005", "BUILDING_ID": 60044, "YEAR_BUILT": 1975, "NUMBER_OF_STORIES": 1, "LIVING_AREA": 1515.0,
         "BEDROOM_COUNT": 4, "BATH_COUNT": 2, "QUALITY_CODE": "6.0", "GARAGE_SIZE": 483.0, "HAS_POOL": "1",
         "DESIGN_TYPE": "Modern Single Family Residence (1950-1990)", "ACTUAL_AREA": 1998.0, "CENTRAL_HEATING": "Yes",
         "CENTRAL_COOLING": "No", "ROOF_TYPE": "Tile/Slate", "CARPORT_SIZE": None, "HAS_FIREPLACE": "Yes"},
        {"PIN": "320233005", "BUILDING_ID": 60045, "YEAR_BUILT": 1975, "NUMBER_OF_STORIES": 1, "LIVING_AREA": 0.0,
         "BEDROOM_COUNT": 0, "BATH_COUNT": 0, "QUALITY_CODE": "6.0", "GARAGE_SIZE": None, "HAS_POOL": "",
         "DESIGN_TYPE": "Residential Garage", "ACTUAL_AREA": 400.0, "CENTRAL_HEATING": "", "CENTRAL_COOLING": "",
         "ROOF_TYPE": "Unknown", "CARPORT_SIZE": 200.0, "HAS_FIREPLACE": "No"}]), c.inventory_dir / "property_char.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    assert p["320233005"]["address"] == "569 CAMINO LOS GALLOS PERRIS CA 92571" and p["673131025"]["address"] == "34040 DATE PALM DR CATHEDRAL CITY CA 92234"
    assert -117.2 < p["320233005"]["lon"] < -117.1 and 33.8 < p["320233005"]["lat"] < 33.9
    assert p["320233005"]["land_use"] == "Single Family Dwelling" and p["320233005"]["lot_sqft"] == 10019
    h, g = read(c.curated("characteristics"))
    assert (h["year_built"], h["living_area_sqft"], h["bedrooms"], h["bathrooms"], h["garage_sqft"], h["pool"], h["grade"]) == (1975, 1515, 4, 2, 483, True, "6.0")
    assert (h["building_sqft"], h["heating"], h["cooling"], h["roof_type"]) == (None, "Central heating", "No central A/C", "Tile/Slate")
    assert (g["building_sqft"], g["heating"], g["roof_type"], g["carport_sqft"]) == (400, None, None, 200)
    assert (h["fireplaces"], g["fireplaces"]) == (1, 0)
    out = {r["apn"]: r for r in read(c.curated("assessments"))}
    a, b = out["320233005"], out["673131025"]
    assert a["land_assessed_value"] == 65512 and a["improvement_assessed_value"] == 110111 and a["total_assessed_value"] == 175623
    assert a["homeowner_exemption"] == 7000 and a["other_exemption"] == 1000 and a["total_taxable_value"] == 167623
    assert b["land_assessed_value"] is None and b["total_taxable_value"] is None


def test_placer_parser():
    c = get_county("CA/placer")
    pq.write_table(pa.Table.from_pylist([
        {"apn": "045600024000", "address": "1 TEST ST ROSEVILLE CA 95678", "lat": 38.7, "lon": -121.3, "taxable": True,
         "land_use_code": "01", "land_use": "SINGLE FAM RES, HALF PLEX", "land": 260100.0, "improvement": 806310.0},
        {"apn": "017410073000", "address": None, "lat": 38.8, "lon": -121.2, "taxable": False,    # common area
         "land_use_code": None, "land_use": None, "land": 0.0, "improvement": 0.0},
        {"apn": "045600025000", "address": None, "lat": 38.7, "lon": -121.3, "taxable": True,    # blank use in the layer
         "land_use_code": None, "land_use": None, "land": 0.0, "improvement": 0.0},
    ]), c.inventory_dir / "parcels.parquet")
    pq.write_table(pa.Table.from_pylist([
        {"Asmt": "045600024000", "LandValue": 260100, "Structure": 806310},
        {"Asmt": "017410073000", "LandValue": 0, "Structure": 0},
    ]), c.inventory_dir / "public_parcels.parquet")
    row = lambda k, v: f'<tr> <td class="font-weight-bolder">{k}</td> <td>{v}</td> </tr>'
    table = lambda cap, rows: f'<table><caption class="fs--25">{cap}</caption>' + "".join(row(k, v) for k, v in rows) + "</table>"
    page = (table("Property Information", [("Assessor Parcel Number(APN)", "045-600-024-000"), ("Tax Rate Area(TRA)", "001054"),
                                           ("Current Document Number", "2021R0072978"), ("Current Document Date", "6/2/2021"),
                                           ("Property Type", "SINGLE FAM RES"), ("Lot Size(SqFt)", "21883.00")])
            + table("Roll Values", [("Land", "$260,100"), ("Structural Imprv", "$806,310"), ("Fixtures Real Property", "$0"),
                                    ("Growing Imprv.", "$0"), ("Total land &amp; Improvements", "$1,066,410"),
                                    ("Fixtures Personal Property", "$0"), ("Personal Property", "$0"), ("Manufactured Homes", "$0"),
                                    ("Homeowners Exemption(HOX)", "$7,000"), ("Other Exemptions", "$0"),
                                    ("Net Assessed Value", "$1,059,410")])
            + table("Building Description", [("Building Seq. Number", "1"), ("Building Square Footage", "984"),
                                             ("Number of units", "1"), ("Building Type", "Residence"), ("Garage Size", "400.00"),
                                             ("Year Built", "1972"), ("Bedrooms", "3"), ("Full Baths", "2"), ("Half Baths", "1"),
                                             ("FirePlaces", "1 "), ("Pools", "")]))
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    for apn in ("045600024000", "045600025000"):
        db.execute("INSERT INTO raw VALUES (?, 'ok', ?, '')", (apn, zlib.compress(page.encode())))
    db.commit()
    db.close()
    c.module("parser").run(c)
    out = {r["apn"]: r for r in read(c.curated("assessments"))}
    a, b = out["045600024000"], out["017410073000"]
    assert a["land_assessed_value"] == 260100 and a["improvement_assessed_value"] == 806310 and a["total_assessed_value"] == 1066410
    assert a["homeowner_exemption"] == 7000 and a["other_exemption"] == 0 and a["total_taxable_value"] == 1059410
    assert b["land_assessed_value"] is None and b["homeowner_exemption"] is None    # no page: no ArcGIS fallback
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    assert p["045600024000"]["address"] == "1 TEST ST ROSEVILLE CA 95678" and p["017410073000"]["lat"] == 38.8
    assert (p["045600024000"]["lot_sqft"], p["045600024000"]["tax_rate_area"]) == (21883, "001054")
    assert (p["045600024000"]["land_use_code"], p["045600024000"]["land_use"]) == ("01", "SINGLE FAM RES, HALF PLEX")    # layer pair
    assert (p["045600025000"]["land_use_code"], p["045600025000"]["land_use"]) == ("01", "SINGLE FAM RES")    # Assessor type
    assert (p["017410073000"]["land_use_code"], p["017410073000"]["land_use"]) == (None, None)
    h = read(c.curated("characteristics"))[0]
    assert (h["living_area_sqft"], h["bathrooms"], h["year_built"], h["garage_sqft"], h["fireplaces"], h["pool"]) == (984, 2.5, 1972, 400, 1, False)
    assert not c.curated("sales").exists()    # deeds have no price


def test_megabyte_counties_use_shared_code():
    for name in ("CA/placer", "CA/el_dorado", "CA/san_joaquin", "CA/tulare", "CA/yolo"):
        c = get_county(name)
        assert c.get("megabyte") and c.module("scraper").run.__module__ == "scrapers.CA.megabyte"
        assert c.module("parser").run.__module__ == "scrapers.CA.megabyte"


def test_santa_clara_parser():
    """Assessor roll layer -> assessments; Assessor situs first, county parcel layer for lat/lon and missing addresses."""
    c = get_county("CA/santa_clara")
    pq.write_table(pa.Table.from_pylist([
        {"apn": "27715017", "address": "382 RICHMOND AV SAN JOSE CA 95128", "lat": 37.32, "lon": -121.92},
        {"apn": "00101001", "address": "1 OLD ST PALO ALTO CA", "lat": 37.4, "lon": -122.1},    # not on the roll
    ]), c.inventory_dir / "parcels.parquet")
    pq.write_table(pa.Table.from_pylist([{"APN": "27715017", "TAX_RATE_AREA": 17010}, {"APN": "00101001", "TAX_RATE_AREA": 9001}]),
                   c.inventory_dir / "arcgis_parcels.parquet")
    roll = dict.fromkeys(["APN", "FEATURE", "TRA", "LAND", "IMPROV", "FIXED_EQ", "STRUCTURE", "PERS_PROP", "HO_EX_VAL", "EXVAL_2",
                          "HOUSE_NUM", "HOUSE_SUFF", "ST_DIR", "ST_NAME", "ST_TYP", "UNIT_NUM", "CITY", "SITUS_ZIP"])
    pq.write_table(pa.Table.from_pylist([
        {**roll, "APN": "27715017", "FEATURE": "PAR", "TRA": 17010, "LAND": 780861, "IMPROV": 373695, "FIXED_EQ": 0,    # real 2026 roll
         "STRUCTURE": 0, "PERS_PROP": 0, "HO_EX_VAL": 7000, "EXVAL_2": 0, "HOUSE_NUM": 382, "HOUSE_SUFF": "    ", "ST_DIR": "  ",
         "ST_NAME": "RICHMOND              ", "ST_TYP": "AV", "UNIT_NUM": "            ", "CITY": "SAN JOSE       ", "SITUS_ZIP": "95128"},
        {**roll, "APN": "14205061", "FEATURE": "OVERFL PAR", "TRA": 93030, "LAND": 20, "IMPROV": 65973686, "FIXED_EQ": 0,
         "STRUCTURE": 0, "PERS_PROP": 0, "HO_EX_VAL": 0, "EXVAL_2": 65973706, "HOUSE_NUM": 0},    # fully exempt, no situs
        {**roll, "APN": "", "FEATURE": "COM"}]), c.raw_dir / "raw.parquet")    # common area: no APN
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    assert set(p) == {"27715017", "00101001", "14205061"}
    assert p["27715017"]["address"] == "382 RICHMOND AV SAN JOSE CA 95128" and p["27715017"]["tax_rate_area"] == "17010"
    assert p["00101001"]["address"] == "1 OLD ST PALO ALTO CA" and p["00101001"]["tax_rate_area"] == "9001"
    assert p["14205061"]["address"] is None and p["14205061"]["lat"] is None and p["14205061"]["tax_rate_area"] == "93030"
    out = {r["apn"]: r for r in read(c.curated("assessments"))}
    a, x = out["27715017"], out["14205061"]
    assert set(out) == {"27715017", "14205061"} and "total_tax" not in a
    assert a["land_assessed_value"] == 780861 and a["improvement_assessed_value"] == 373695 and a["total_assessed_value"] == 1154556
    assert a["homeowner_exemption"] == 7000 and a["total_taxable_value"] == 1147556
    assert x["other_exemption"] == 65973706 and x["total_taxable_value"] == 0


def test_scrape_parcels(monkeypatch, capsys):
    """Shared loop: saves statuses, pauses on a block, retries errors at the end, honours --limit."""
    monkeypatch.setattr(scrape, "PAUSE", 0.2)
    c = get_county("CA/san_diego")
    c.cfg["scrape"] = {"rate": 200}
    calls = []

    def fetch(session, apn):
        calls.append(apn)
        if apn == "3" and calls.count("3") == 1:
            return "blocked", "HTTP 403"
        if apn == "4" and calls.count("4") == 1:
            raise ConnectionError("reset")
        return ("no_data", None) if apn == "5" else ("ok", f"body {apn}")

    scrape.scrape_parcels(c, [str(i) for i in range(10)], fetch, new_session=lambda: None, limit=8)
    assert "blocked: all requests pause 0.0 min, then 140.0 req/s" in capsys.readouterr().out    # a block lowers the rate
    db = sqlite3.connect(c.raw_dir / "raw.db")
    rows = dict(db.execute("SELECT apn, status FROM raw").fetchall())
    assert len(rows) == 8 and "8" not in rows                          # --limit
    assert rows["3"] == rows["4"] == "ok" and rows["5"] == "no_data"   # block and error retried
    assert zlib.decompress(db.execute("SELECT body FROM raw WHERE apn = '1'").fetchone()[0]) == b"body 1"


def test_scrape_parcels_slows_down_on_errors(monkeypatch, capsys):
    """10% of a batch failing (no HTTP status, e.g. dropped connections) lowers the rate; the parcels are retried."""
    c = get_county("CA/san_diego")
    c.cfg["scrape"] = {"rate": 200}
    seen = set()

    def fetch(session, apn):
        if int(apn) % 10 == 0 and apn not in seen:
            seen.add(apn)
            raise ConnectionError("remote end closed connection")
        return "ok", apn

    scrape.scrape_parcels(c, [str(i) for i in range(100)], fetch, new_session=lambda: None)
    assert "10% errors in the last batch: slowing to 140.0 req/s" in capsys.readouterr().out
    assert sqlite3.connect(c.raw_dir / "raw.db").execute("SELECT count(*) FROM raw WHERE status = 'ok'").fetchone()[0] == 100


def test_cook_parser():
    """Market value: AV / level for class 2, scraped for class 6; one assessments file per stage."""
    from parcelroll import schema
    c = get_county("IL/cook")
    s = lambda rows: pa.Table.from_pylist([{k: (None if v is None else str(v)) for k, v in r.items()} for r in rows])
    av = dict.fromkeys(["certified_land", "certified_bldg", "certified_tot", "certified_hie",
                        "board_land", "board_bldg", "board_tot", "board_hie"])
    pq.write_table(s([
        {**av, "pin": "A", "class": "203", "mailed_land": 9360, "mailed_bldg": 29640, "mailed_tot": 39000, "mailed_hie": 0,
         "certified_land": 9360, "certified_bldg": 29640, "certified_tot": 39000, "certified_hie": 0},
        {**av, "pin": "B", "class": "663", "mailed_land": 300, "mailed_bldg": 900, "mailed_tot": 1200, "mailed_hie": 0,
         "certified_land": 200, "certified_bldg": 900, "certified_tot": 1100, "certified_hie": 0},
        {**av, "pin": "C", "class": "EX", "mailed_land": 0, "mailed_bldg": 0, "mailed_tot": 0, "mailed_hie": 0},
    ]), c.raw_dir / "assessed_values.parquet")
    pq.write_table(s([{"pin": p, "class": k, "lat": 41.9, "lon": -87.7, "tax_code": "16001", "nbhd_code": "16100"}
                      for p, k in (("A", "203"), ("B", "663"), ("C", "EX"), ("D", "299"))]), c.raw_dir / "parcel_universe.parquet")
    pq.write_table(s([{"pin": "A", "prop_address_full": "101 S HI-LUSI AVE", "prop_address_city_name": "MOUNT PROSPECT",
                       "prop_address_zipcode_1": "60056"}]), c.raw_dir / "addresses.parquet")
    pq.write_table(s([{"pin": "A", "card": "1.0", "char_type_resd": "1 Story", "char_yrblt": "1955", "char_bldg_sf": "1200",
                       "char_land_sf": "8000", "char_beds": "3", "char_fbath": "1", "char_hbath": "1", "char_apts": "None",
                       "char_cnst_qlty": "Average", "char_repair_cnd": "Average", "char_gar1_size": "2 cars",
                       "char_bsmt": "Full", "char_frpl": "1.0", "char_rooms": "6.0", "char_heat": "Warm Air Furnace",
                       "char_air": "Central A/C", "char_roof_cnst": "Shingle + Asphalt", "char_ext_wall": "Frame"}]),
                   c.raw_dir / "residential.parquet")
    pq.write_table(s([{"pin": "D", "card": "1", "char_yrblt": "2001", "char_unit_sf": "900", "char_bedrooms": "2",
                       "char_full_baths": "2", "char_half_baths": None, "is_parking_space": "false", "is_common_area": "false"},
                      {"pin": "E", "card": "1", "char_yrblt": "2001", "char_unit_sf": None, "char_bedrooms": None,
                       "char_full_baths": None, "char_half_baths": None, "is_parking_space": "true", "is_common_area": "false"}]),
                   c.raw_dir / "condos.parquet")
    pq.write_table(s([{"pin": p, "sale_date": "2025-04-28T00:00:00.000", "sale_price": "1800000", "doc_no": "2512110008",
                       "num_parcels_sale": "2.0", "deed_type": "Trustee", "mydec_deed_type": None} for p in ("A", "B")]
                    + [{"pin": "A", "sale_date": "2020-01-02T00:00:00.000", "sale_price": None, "doc_no": "2000200001",     # no price
                        "num_parcels_sale": "1.0", "deed_type": "Quit Claim", "mydec_deed_type": None},
                       {"pin": "Z", "sale_date": "2001-05-01T00:00:00.000", "sale_price": "90000", "doc_no": "0100500001",    # retired PIN
                        "num_parcels_sale": "1.0", "deed_type": "Warranty", "mydec_deed_type": None}]),
                   c.raw_dir / "sales.parquet")
    columns = [col for col, _ in c.module("parser").COMMERCIAL_COLUMNS.values()]
    work = {**dict.fromkeys(columns), "pins": "B", "township": "Elk Grove", "bldgsf": "27346.0", "landsf": "48144.0", "investmentrating": "a",
            "property_type_use": "Retail-Big Box Retail", "tot_units": None, "stories": "2.0", "vacancy": "0.1", "caprate": "0.085",
            "noi": "300000.5", "finalmarketvalue": "3869000.0"}
    pq.write_table(s([{**work, "keypin": "B", "year": "2022", "yearbuilt": "1990.0", "finalmarketvalue": "1.0"},
                      {**work, "keypin": "B", "year": "2025", "yearbuilt": "2014.0"}]), c.raw_dir / "commercial.parquet")
    (c.raw_dir / "class_dict.csv").write_text("class_code,class_desc\n203,One story residence\n", encoding="utf-8")
    row = lambda *cells: "<tr>" + "".join(f"<td class=DataletData>{x}</td>" for x in cells) + "</tr>"
    side = lambda k, v: f'<tr><td class="DataletSideHeading">{k}</td><td class="DataletData">{v}</td></tr>'
    body = {"summary": row("Year", "Process Name", "Total MV", "Land AV", "Bldg AV", "Total AV")
                       + row("2026", "CCAOFINAL", "$11,000", "$200", "$900", "$1,100")
                       + row("2026", "CCAOVALUE", "$12,000", "$300", "$900", "$1,200")
                       + row("2025", "BORVALUE", "$9,000", "$100", "$800", "$900"),
            "current": side("Tax Year", "2026") + side("Process Name", "CCAOFINAL")
                       + side("Land MV", "$2,000") + side("Building MV", "$9,000")}
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    db.execute("INSERT INTO raw VALUES ('B', 'ok', ?, '')", (zlib.compress(json.dumps(body).encode()),))
    db.commit()
    c.module("parser").run(c)

    mailed = {r["apn"]: r for r in read(c.curated("assessments_mailed"))}
    certified = {r["apn"]: r for r in read(c.curated("assessments_certified"))}
    assert list(mailed["A"]) == schema.ASSESSMENTS.names and len(mailed) == 3 and len(certified) == 2
    assert read(c.curated("assessments_final")) == []
    a = certified["A"]
    assert (a["land_market_value"], a["improvement_market_value"], a["total_market_value"]) == (93600, 296400, 390000)
    b = certified["B"]
    assert (b["land_market_value"], b["improvement_market_value"], b["total_market_value"]) == (2000, 9000, 11000)
    b = mailed["B"]    # different values from the latest stage: only the total is known
    assert (b["land_market_value"], b["improvement_market_value"], b["total_market_value"]) == (None, None, 12000)
    assert mailed["C"]["total_market_value"] is None and mailed["C"]["total_assessed_value"] == 0

    parcels = {r["apn"]: r for r in read(c.curated("parcels"))}
    assert parcels["A"]["address"] == "101 S HI-LUSI AVE, MOUNT PROSPECT, IL 60056"
    assert parcels["A"]["land_use"] == "One story residence" and parcels["A"]["lot_sqft"] == 8000
    assert parcels["B"]["address"] is None and parcels["A"]["tax_rate_area"] == "16001"
    assert parcels["B"]["lot_sqft"] == 48144    # commercial worksheet land area
    chars = {r["apn"]: r for r in read(c.curated("characteristics"))}
    assert set(chars) == {"A", "B", "D"}    # parking space left out
    b = chars["B"]    # commercial building: newest worksheet
    assert (b["building_sqft"], b["living_area_sqft"], b["year_built"], b["grade"]) == (27346, None, 2014, "A")
    assert b["building_type"] == "Retail-Big Box Retail" and chars["A"]["building_sqft"] is None
    assert not c.curated("commercial_valuations").exists()
    assert chars["A"]["bathrooms"] == 1.5 and chars["A"]["stories"] == 1 and chars["A"]["garage_spaces"] == 2
    assert (chars["A"]["total_rooms"], chars["A"]["heating"], chars["A"]["cooling"], chars["A"]["roof_type"],
            chars["A"]["exterior_wall"], b["stories"]) == (6, "Warm Air Furnace", "Central A/C", "Shingle + Asphalt", "Frame", 2)
    assert chars["A"]["units"] == 1 and chars["A"]["basement_type"] == "Full" and chars["A"]["building_number"] == 1
    assert chars["A"]["fireplaces"] == 1 and chars["D"]["fireplaces"] is None
    assert chars["D"]["living_area_sqft"] == 900 and chars["D"]["bathrooms"] == 2
    sales = read(c.curated("sales"))
    assert len(sales) == 2 and str(sales[0]["sale_date"]) == "2025-04-28" and sales[0]["num_parcels"] == 2
    assert sales[0]["document_number"] == "2512110008" and sales[0]["deed_type"] == "Trustee"


def test_scrape_parcels_stops_when_site_is_down(monkeypatch, capsys, sent):
    """3 consecutive batches with 50%+ errors stop the run with a warning."""
    monkeypatch.setattr(scrape, "PAUSE", 0)
    c = get_county("CA/san_diego")
    c.cfg["scrape"] = {"rate": 200}
    calls = []

    def fetch(session, apn):
        calls.append(apn)
        raise ConnectionError("down")

    scrape.scrape_parcels(c, [str(i) for i in range(200)], fetch, new_session=lambda: None)    # 1 batch per round
    out = capsys.readouterr().out
    assert "3 batches in a row with 50%+ errors; stopping" in out and "WARNING: 200 parcels not fetched" in out
    assert len(calls) == 600    # first run + 2 retry rounds, then stopped (no 3rd retry round)
    assert sent == [("San Diego County, CA: scrape stopped", "urgent")]



def test_scrape_parcels_waits_out_a_block(monkeypatch, capsys, sent):
    """A block that lasts several pauses lowers the rate once, keeps retrying, and finishes when it lifts."""
    monkeypatch.setattr(scrape, "PAUSE", 0.1)
    c = get_county("CA/san_diego")
    c.cfg["scrape"] = {"rate": 200}
    blocked_calls = []

    def fetch(session, apn):
        if len(blocked_calls) < 400:    # the first 400 answers are blocks
            blocked_calls.append(apn)
            return "blocked", "Request Rejected"
        return "ok", apn

    scrape.scrape_parcels(c, [str(i) for i in range(100)], fetch, new_session=lambda: None)
    out = capsys.readouterr().out
    assert "then 140.0 req/s" in out and "then 98.0" not in out    # rate lowered once, not per pause
    assert "stopping" not in out
    assert sent == [("San Diego County, CA: scrape paused", "high"), ("San Diego County, CA: scrape resumed", "default")]    # one message per block
    assert sqlite3.connect(c.raw_dir / "raw.db").execute("SELECT count(*) FROM raw WHERE status = 'ok'").fetchone()[0] == 100


def test_megabyte_fetch_statuses(monkeypatch):
    """A print view without a record and a 404 are no_data; 403 is a block; another parcel's page is an error."""
    from scrapers.CA import megabyte
    captured = {}
    monkeypatch.setattr(megabyte, "parcel_list", lambda county: [])
    monkeypatch.setattr(megabyte, "scrape_parcels", lambda county, apns, fetch, limit=None: captured.update(fetch=fetch))
    megabyte.scrape(get_county("CA/yolo"))
    page = lambda apn: f"<title>Print | Yolo  County </title>Assessor Parcel Number(APN)</td> <td>{apn}</td><table></table>"
    answers = {"1": (200, page("001-010-001-001")), "2": (200, "<title>Print | Yolo  County </title><table></table>"),
               "3": (404, ""), "4": (403, "Service Temporarily Unavailable"), "5": (200, page("001-010-002-005"))}

    class Session:
        def get(self, url, timeout):
            code, text = answers[url.rsplit("/", 1)[1][-1]]
            return type("R", (), {"status_code": code, "text": text})()

    statuses = {k: captured["fetch"](Session(), "00101000100" + k)[0] for k in answers}
    assert statuses == {"1": "ok", "2": "no_data", "3": "no_data", "4": "blocked", "5": "error"}


def test_megabyte_situs_address():
    from scrapers.CA.megabyte import situs
    assert situs({"SitusAddr": "28311 N HELEN WY THORNTON (Unincorporated) 95686"}, "x") == "28311 N HELEN WY THORNTON 95686"
    assert situs({"SitusAddr": "PLACERVILLE 95667"}, "0") is None
    assert situs({}, "885 OAK TERRACE") == "885 OAK TERRACE"


def test_sonoma_parser():
    c = get_county("CA/sonoma")
    cols = ["Asmt", "Value601RollYear", "SitusFormatted1", "SitusFormatted2", "SitusStreetNo", "LandSizeAcres", "LandSizeSqft",
            "Lat", "Long", "UseCode", "UseCodeDescription", "UseCodeType", "TaxRateArea", "HasPool"] + [
            f"Value601{k}" for k in ("Land", "Structure", "Growing", "Fixtures", "FixturesRP", "PPBusiness", "PPMobileHome",
                                     "ExemptionHomeowner", "ExemptionOther", "NetValue")] + [
            f"BuildingPrimary{k}" for k in ("Size", "YearBuilt", "EffectiveYear", "BedRooms", "Baths", "HalfBaths",
                                            "UnitCount", "Stories", "QualityClass", "GrgeAttached", "FirePlaces", "TotalRooms", "Carport")] + [
            "BuildingIsPrimary", "BuildingIsSecondary", "BuildingSecondaryCount", "BuildingSecondarySize",
            "BuildingSecondaryUnitCount", "BuildingSecondaryGrgeAttached", "BuildingSecondaryGrgeDetached", "BuildingSecondaryCarport"] + [
            f"Sale{k}" for k in ("RecordingDate", "DocNum", "SalesPrice", "TranserType", "MultiParcel", "PriorRecordingDate",
                                 "PriorDocNum", "PriorSalesPrice", "PriorTransferType", "PriorMultiParcel")]
    motel = {**dict.fromkeys(cols), "Asmt": "001011004000", "Value601RollYear": 2026, "SitusFormatted1": "721 CLOVERDALE BLVD N",
             "SitusFormatted2": "CLOVERDALE CA", "SitusStreetNo": "721", "LandSizeAcres": 0.77, "LandSizeSqft": 27593,
             "Lat": 38.813018, "Long": -123.02331842, "UseCode": "0062", "UseCodeDescription": "MOTEL/50 UNITS OR LESS W/KIT",
             "UseCodeType": "Commercial", "TaxRateArea": "001011", "HasPool": 0, "Value601Land": 848966, "Value601Structure": 2006531,
             "Value601PPBusiness": 8530, "Value601NetValue": 2864027, "BuildingIsPrimary": 1, "BuildingPrimarySize": 4705,
             "BuildingPrimaryYearBuilt": 1952, "BuildingPrimaryEffectiveYear": 1952, "BuildingPrimaryBedRooms": 16,
             "BuildingPrimaryBaths": 16, "BuildingPrimaryHalfBaths": 0, "BuildingPrimaryUnitCount": 16, "BuildingPrimaryStories": 1,
             "BuildingPrimaryQualityClass": "MC050B", "BuildingPrimaryTotalRooms": 17, "BuildingPrimaryCarport": 0, "BuildingIsSecondary": 0, "SaleRecordingDate": 1682924400000,
             "SaleDocNum": "2023R018668", "SaleSalesPrice": 2700000, "SaleTranserType": "FV", "SaleMultiParcel": 0,
             "SalePriorRecordingDate": 945244800000, "SalePriorDocNum": "1999R151880", "SalePriorSalesPrice": 350000,
             "SalePriorTransferType": "FV", "SalePriorMultiParcel": 0}
    rows = [motel, {**motel, "SitusFormatted1": "dup"},                                    # extra polygon of the same parcel
            {**dict.fromkeys(cols), "Asmt": "002011001000", "Value601RollYear": 2025, "SitusFormatted2": "CLOVERDALE CA",
             "BuildingIsPrimary": 0, "BuildingIsSecondary": 1, "BuildingSecondaryCount": 2, "BuildingSecondarySize": 1034,
             "BuildingSecondaryCarport": 240, "SaleRecordingDate": 1682924400000, "SaleDocNum": "2023R000001",    # no price
             "SaleSalesPrice": 0, "SaleTranserType": "XX"},
            {**dict.fromkeys(cols), "Asmt": None}]                                          # road
    pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / "raw.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = {r["apn"]: r for r in read(c.curated("assessments"))}
    b, s = read(c.curated("characteristics")), read(c.curated("sales"))
    assert set(p) == set(a) == {"001011004000", "002011001000"}
    assert p["001011004000"]["address"] == "721 CLOVERDALE BLVD N CLOVERDALE CA" and p["002011001000"]["address"] is None
    assert p["001011004000"]["lot_sqft"] == 27593 and p["001011004000"]["land_use"] == "MOTEL/50 UNITS OR LESS W/KIT"
    m = a["001011004000"]
    assert m["other_assessed_value"] == 8530 and m["total_assessed_value"] == 2864027 == m["total_taxable_value"]
    assert a["002011001000"]["total_taxable_value"] is None                                # 2025 roll: not used
    assert b[0]["building_sqft"] == 4705 and b[0]["living_area_sqft"] is None and b[0]["units"] == 16 and b[0]["grade"] == "MC050B"
    assert b[1]["apn"] == "002011001000" and b[1]["building_type"] == "secondary (2 buildings)" and b[1]["building_sqft"] == 1034
    assert (b[0]["total_rooms"], b[0]["carport_sqft"], b[1]["carport_sqft"]) == (17, None, 240)
    assert [(x["sale_date"].isoformat(), x["sale_price"]) for x in s] == [("2023-05-01", 2700000), ("1999-12-15", 350000)]


def test_mariposa_parser():
    c = get_county("CA/mariposa")
    day = lambda iso: int((date.fromisoformat(iso) - date(1970, 1, 1)).total_seconds() * 1000)
    tables = {
        "parcels": [{"OBJECTID": 1, "APN": "001020010000", "lon": -120.1, "lat": 37.6}],
        "tax_roll": [{"OBJECTID": 1, "Asmt": "001020010000", "TRA": "051000", "Acres": "2.0", "Land": "100000",
                      "Structure": "250000", "AddressStreet": "PO BOX 1"},
                     {"OBJECTID": 2, "Asmt": "830000001000", "TRA": "051049", "Acres": "0", "Land": "0", "Structure": "5000",
                      "AddressStreet": None}],
        "situs": [{"OBJECTID": 2, "Asmt": "001020010000", "Sequence": "1", "AddressFull": "3154 GRANITE SPRINGS COULTERVILLE CA 95311"},
                  {"OBJECTID": 1, "Asmt": "001020010000", "Sequence": "0", "AddressFull": "3152 GRANITE SPRINGS COULTERVILLE CA 95311"},
                  {"OBJECTID": 3, "Asmt": "830000001000", "Sequence": "0", "AddressFull": "*UNASSIGNED* FISH CAMP CA 93623"}],
        "exemptions": [{"OBJECTID": 1, "AsmtStatus": "A", "Asmt": "001020010000", "ExemptionCode": "E01", "MaximumAmt": "7000", "ExemptionPct": "1"},
                       {"OBJECTID": 2, "AsmtStatus": "A", "Asmt": "830000001000", "ExemptionCode": "E17", "MaximumAmt": "999999999", "ExemptionPct": "1"}],
        "characteristics": [
            {"OBJECTID": 1, "Asmt": "001020010000", "BldgSeqNum": "1", "YearBuilt": "1998", "BuildingSize": "1657", "BedRooms": "3",
             "BathRooms": "2", "HalfBaths": "1", "QualityClass": "D6.0A   ", "Heating": "FORCED", "CoolingCentralAC": "CentralAC   ",
             "CoolingEvaporative": None, "CoolingRoomWall": None, "CoolingWindow": "Window", "AttachGarageSF": "400",
             "DetachGarageSF": None, "PoolSpa": "C", "StoriesCnt": "1", "TotalRooms": "6.0", "UnitsCnt": None, "EffectiveYear": None, "CarportSF": None},
            {"OBJECTID": 2, "Asmt": "001020010000", "BldgSeqNum": "2", "YearBuilt": "2005", "BuildingSize": "800", "BedRooms": "0",
             "PoolSpa": "S", "Heating": "n/a"},
            {"OBJECTID": 3, "Asmt": "001020010000", "BldgSeqNum": None, "LandSqFt": "87120"}],    # land row, no building
        "sales": [
            {"OBJECTID": 1, "Asmt": "001020010000", "IsGroupSale": "0", "SaleDate": day("2024-06-28"), "ConfirmedSalesPrice": "550000", "DocNum": "2024R1581   "},
            {"OBJECTID": 2, "Asmt": "001020010000", "IsGroupSale": "1", "SaleDate": day("2021-03-01"), "ConfirmedSalesPrice": "612000", "DocNum": "2021R0100"},
            {"OBJECTID": 3, "Asmt": "830000001000", "IsGroupSale": "1", "SaleDate": day("2021-03-01"), "ConfirmedSalesPrice": "612000", "DocNum": "2021R0100"},
            {"OBJECTID": 4, "Asmt": "830000001000", "IsGroupSale": "1", "SaleDate": day("2022-01-05"), "ConfirmedSalesPrice": "90000", "DocNum": "2022R0001"},
            {"OBJECTID": 5, "Asmt": "001020010000", "IsGroupSale": "0", "SaleDate": day("2019-05-01"), "ConfirmedSalesPrice": "300000", "DocNum": "2019R0001"},
            {"OBJECTID": 6, "Asmt": "001020010000", "IsGroupSale": "0", "SaleDate": day("2023-02-05"), "ConfirmedSalesPrice": "1", "DocNum": "2023R0001"},
            {"OBJECTID": 7, "Asmt": "830000001000", "IsGroupSale": "0", "SaleDate": day("2025-01-01"), "ConfirmedSalesPrice": "0", "DocNum": "2025ICONV"}],
    }
    for name, rows in tables.items():
        pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / f"{name}.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = {r["apn"]: r for r in read(c.curated("assessments"))}
    b, s = read(c.curated("characteristics")), read(c.curated("sales"))
    home, mh = p["001020010000"], p["830000001000"]
    assert home["address"] == "3152 GRANITE SPRINGS COULTERVILLE CA 95311" and (home["lat"], home["lot_sqft"]) == (37.6, 87120)
    assert mh["address"] is None and mh["lat"] is None and mh["lot_sqft"] is None and mh["tax_rate_area"] == "051049"
    h = a["001020010000"]
    assert (h["total_assessed_value"], h["homeowner_exemption"], h["other_exemption"], h["total_taxable_value"]) == (350000, 7000, 0, 343000)
    assert (a["830000001000"]["other_exemption"], a["830000001000"]["total_taxable_value"]) == (5000, 0)    # full exemption, capped
    assert [(x["building_number"], x["living_area_sqft"], x["building_sqft"]) for x in b] == [(1, 1657, None), (2, None, 800)]
    assert (b[0]["bathrooms"], b[0]["grade"], b[0]["cooling"], b[0]["garage_sqft"], b[0]["pool"]) == (2.5, "D6.0A", "CentralAC, Window", 400, True)
    assert b[1]["pool"] is False and b[1]["heating"] is None and b[1]["bedrooms"] is None
    assert sorted((x["apn"], x["sale_date"].isoformat(), x["sale_price"], x["num_parcels"]) for x in s) == [
        ("001020010000", "2021-03-01", 612000, 2), ("001020010000", "2024-06-28", 550000, 1),
        ("830000001000", "2021-03-01", 612000, 2), ("830000001000", "2022-01-05", 90000, None)]    # group sale, other parcels missing
    assert {x["document_number"] for x in s} >= {"2024R1581"}


def test_sonoma_dates_before_1970():
    from scrapers.CA.sonoma.parser import day
    assert day(-324950400000).isoformat() == "1959-09-15" and day(1682924400000).isoformat() == "2023-05-01"


def test_san_bernardino_parser():
    c = get_county("CA/san_bernardino")
    roll_cols = ["PARCEL", "USE", "LAND VALUE", "IMPR VALUE", "PERS PROP VALUE", "EXEM VALUE", "HOX INDICATOR", "TRA", "AREA ACRE"]
    (c.raw_dir / "roll.txt").write_text("~".join(roll_cols) + "\n" +
        "0108301020000~0510~91476~169756~0~0~0~4091~0.14\n" + "0108301040000~0510~65833~131664~0~7000~1~4091~0.14\n")
    sfr = ["SFRS-SEQ", "SFRS-CONST-TYPE", "SFRS-CONST-YEAR", "SFRS-EFF-YEAR", "SFRS-SIZE", "SFRS-NBR-BDRM", "SFRS-NBR-BATH",
           "SFRS-FLR2-SIZE", "SFRS-FLR3-SIZE", "SFRS-QUALITY", "SFRS-GARG-STALL", "SFRS-GARG-SQF", "SFRS-BAS1-SIZE",
           "SFRS-BAS2-SIZE", "SFRS-NBR-FIRPLC", "SFRS-POOL-TYPE", "SFRS-TOTAL-ROOM", "SFRS-PORT-STALL", "SFRS-PORT-SQF"]
    oth = ["OTHR-SEQ", "OTHR-USE", "OTHR-STRUC-TYPE", "OTHR-CONST-YEAR", "OTHR-EFF-YEAR", "OTHR-GRO-LEASE", "OTHR-NBR-UNITS",
           "OTHR-AVG-SF-UNITS", "OTHR-NBR-STORIES", "OTHR-STRUC-QUAL"]
    (c.raw_dir / "characteristics.txt").write_text("~".join(["PARCEL-NBR"] + sfr + oth) + "\n" +
        "0108301020000~1~D~1956~1956~1150~4~2~0~0~50~2~441~0~0~0~2~7~1~200~0~    ~ ~0~0~0~0~0~0~ \n" +
        "0108301040000~0~ ~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~1~0611~D~1973~1973~0~6~900~2~A\n")
    pq.write_table(pa.Table.from_pylist([
        {"PRCLNUM": "010830102", "FULLADDR": "1357 N Amador Ave Unit A", "UNITID": "A", "MUNICIPALITY": "Ontario", "ROV_ZIPC": "91764", "STATUS": "Current", "lon": -117.1, "lat": 34.1},
        {"PRCLNUM": "010830102", "FULLADDR": "1357 N Amador Ave", "UNITID": None, "MUNICIPALITY": "Ontario", "ROV_ZIPC": "91764", "STATUS": "Current", "lon": -117.6, "lat": 34.08}]),
        c.raw_dir / "address_points.parquet")
    pq.write_table(pa.Table.from_pylist([{"APN": "010830104", "NEIGHBOR": "0711", "Latitude": "34.09", "Longitude": "-117.63"}]),
                   c.raw_dir / "parcel_layer.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = {r["apn"]: r for r in read(c.curated("assessments"))}
    b = {r["apn"]: r for r in read(c.curated("characteristics"))}
    assert p["0108301020000"]["address"] == "1357 N Amador Ave Ontario 91764" and p["0108301020000"]["lat"] == 34.08    # no-unit address
    assert p["0108301040000"]["address"] is None and p["0108301040000"]["lat"] == 34.09 and p["0108301040000"]["neighborhood"] == "0711"
    assert a["0108301020000"]["total_taxable_value"] == 261232 and a["0108301040000"]["homeowner_exemption"] == 7000
    assert a["0108301040000"]["total_taxable_value"] == 190497
    h, o = b["0108301020000"], b["0108301040000"]
    assert (h["living_area_sqft"], h["bedrooms"], h["bathrooms"], h["garage_sqft"], h["pool"], h["grade"]) == (1150, 4, 2, 441, True, "50")
    assert (o["building_number"], o["building_sqft"], o["units"], o["stories"], o["living_area_sqft"]) == (101, 5400, 6, 2, None)
    assert (h["total_rooms"], h["carport_spaces"], h["carport_sqft"], o["total_rooms"]) == (7, 1, 200, None)
    assert not c.curated("sales").exists()


def test_fields_profile(capsys):
    """fields.parquet: observed counts against the stm.yaml fields; declare prints an stm skeleton from filled columns."""
    from dataclasses import replace
    from parcelroll import profile, schema
    c = get_county("CA/sonoma")
    schema.write(pa.Table.from_pylist([{"apn": "1", "county_fips": "06097", "living_area_sqft": 1200.0, "heating": " "},
                                       {"apn": "2", "county_fips": "06097", "building_sqft": 900.0}], schema.CHARACTERISTICS),
                 schema.CHARACTERISTICS, c.curated("characteristics"))
    profile.declare(c)
    out = capsys.readouterr().out
    assert "characteristics:" in out and "    living_area_sqft:" in out and "    building_sqft:" in out and "heating" not in out
    profile.run(replace(c, stm=stm(characteristics=["apn", "county_fips", "living_area_sqft", "bedrooms"])))
    rows = {r["field"]: r for r in read(c.curated("fields"))}
    assert (rows["living_area_sqft"]["filled"], rows["living_area_sqft"]["filled_pct"], rows["living_area_sqft"]["status"]) == (1, 50.0, "ok")
    assert rows["bedrooms"]["status"] == "missing" and rows["building_sqft"]["status"] == "unexpected"
    assert rows["heating"]["status"] == "not_provided" and rows["heating"]["filled"] == 0    # blank text counts as empty
    out = capsys.readouterr().out
    assert "characteristics.bedrooms is missing" in out and "characteristics.building_sqft is unexpected" in out
    profile.run(replace(c, stm=None))
    assert {r["status"] for r in read(c.curated("fields"))} == {"undeclared"}


def test_scrape_record_and_manifest(capsys):
    """scrape.json counts the parcel list in raw.db; manifest.json is ready only when complete and fields check out."""
    import json as js
    from dataclasses import replace
    from parcelroll import manifest, profile, schema
    from parcelroll.scrape import record
    c = get_county("CA/sonoma")
    c = replace(c, stm=stm(parcels=["apn", "county_fips"]))
    db = sqlite3.connect(c.raw_dir / "raw.db")
    db.execute("CREATE TABLE raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    db.executemany("INSERT INTO raw VALUES (?, ?, NULL, '')", [("1", "ok"), ("2", "no_data"), ("3", "error"), ("9", "ok")])
    db.commit()
    db.close()
    r = record(c, ["1", "2", "3", "4"])    # 3 failed, 4 never fetched, 9 not in the list
    assert (r["expected"], r["fetched"], r["not_fetched"], r["complete_pct"]) == (4, 2, 2, 50.0)
    assert r["statuses"] == {"error": 1, "no_data": 1, "ok": 1}
    schema.write(pa.Table.from_pylist([{"apn": "1", "county_fips": "06097"}], schema.PARCELS), schema.PARCELS, c.curated("parcels"))
    m = manifest.run(c, profile.run(c))
    assert not m["ready"] and m["problems"] == ["scrape 50.0% complete (2 of 4 parcels not fetched; need 99.0%)"]
    assert m["files"] == {"parcels": 1} and m["fields"] == {"not_provided": 10, "ok": 2} and "commit" in m["code"]
    assert js.loads((c.folder("curated") / "manifest.json").read_text())["ready"] is False
    record(c, ["1", "2"])
    assert manifest.run(c, profile.run(c))["ready"] and "READY" in capsys.readouterr().out
    schema.write(pa.Table.from_pylist([{"apn": "1-2", "county_fips": "06097"}], schema.ASSESSMENTS), schema.ASSESSMENTS,
                 c.curated("assessments"))
    m = manifest.run(c, profile.run(replace(c, stm=stm(parcels=["apn", "county_fips"], assessments=["apn", "county_fips"]))))
    assert m["problems"] == ["assessments: 1 APNs with characters other than letters and digits", "assessments: 1 APNs not in parcels"]


def test_megabyte_unique_buildings():
    """Tables with data are kept; numbered empty tables only on improved parcels; blank tables and exact repeats dropped."""
    from scrapers.CA.megabyte import unique_buildings
    row = lambda n, **kw: {"apn": "1", "county_fips": "06061", "building_number": n, "building_type": None, "year_built": None,
                           "living_area_sqft": None, "building_sqft": None, "bedrooms": None, "bathrooms": None, "units": None,
                           "garage_sqft": None, "fireplaces": 0, "pool": False, **kw}
    home, blank, stub = row(1, year_built=1936, living_area_sqft=1856.0), row(None), row(2)
    assert unique_buildings([home, blank, dict(home), stub]) == [home]
    assert [r["building_number"] for r in unique_buildings([home, blank, stub], improved=True)] == [1, 2]
    assert unique_buildings([stub], improved=True)[0]["fireplaces"] is None
    two = unique_buildings([row(1, year_built=1900), row(1, year_built=1940)])
    assert [(r["building_number"], r["year_built"]) for r in two] == [(1, 1900), (1, 1940)]    # Assessor numbers kept


def test_copy_parcel_columns():
    """apn_source and address come from parcels in every file; apn_source defaults to apn."""
    from parcelroll import schema
    from parcelroll.cli import copy_parcel_columns
    c = get_county("CA/alameda")
    schema.write(pa.Table.from_pylist([{"apn": "087000903900", "apn_source": "87-9-39", "address": "1 MAIN ST"},
                                       {"apn": "087009300900", "address": None}], schema.PARCELS), schema.PARCELS, c.curated("parcels"))
    schema.write(pa.Table.from_pylist([{"apn": "087009300900", "total_assessed_value": 2.0},
                                       {"apn": "087000903900", "total_assessed_value": 1.0, "address": "stale"}], schema.ASSESSMENTS),
                 schema.ASSESSMENTS, c.curated("assessments"))
    copy_parcel_columns(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = read(c.curated("assessments"))
    assert p["087009300900"]["apn_source"] == "087009300900" and p["087000903900"]["apn_source"] == "87-9-39"
    assert [(r["apn"], r["apn_source"], r["address"], r["total_assessed_value"]) for r in a] == [
        ("087009300900", "087009300900", None, 2.0), ("087000903900", "87-9-39", "1 MAIN ST", 1.0)]    # row order kept


def test_stm_files(tmp_path):
    """Every stm.yaml names schema columns, defined sources and only known keys; the workbook has one sheet per county."""
    from openpyxl import load_workbook
    from parcelroll import schema, stm as stm_book
    columns = {"parcels": schema.PARCELS.names, "assessments": schema.ASSESSMENTS.names,
               "characteristics": schema.CHARACTERISTICS.names, "sales": schema.SALES.names}
    counties = stm_book.counties()
    assert counties
    for c in counties:
        sources = c.stm["sources"]
        for name, spec in c.declared.items():
            assert spec[:3] == ["apn", "apn_source", "county_fips"], (c.id, name)
            assert set(spec) <= set(columns[name]), (c.id, name, set(spec) - set(columns[name]))
            for col, m in c.stm[name]["fields"].items():
                assert set(m) <= {"source", "field", "rule", "fallback"} and m["source"] in sources, (c.id, name, col)
    path = stm_book.write(tmp_path / "stm.xlsx")
    assert load_workbook(path).sheetnames == ["overview"] + [f"{c.state} {c.county}" for c in counties]


def test_notify_without_topic_sends_nothing(monkeypatch):
    from parcelroll import notify
    monkeypatch.setattr(notify.requests, "post", lambda *a, **k: pytest.fail("posted"))
    assert notify.send("title", "message") is None


def test_watch_stalled_and_moving_again(tmp_path, sent):
    import os
    import time
    from parcelroll import watch
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "CA_yolo.log").write_text("== CA/yolo year=2026 started 2026-12-30 04:58\n  300/66,058\n", encoding="utf-8")
    (logs / "CA_tulare.log").write_text("== CA/tulare year=2026 started x\n== CA/tulare done x\n", encoding="utf-8")
    old = time.time() - 3600
    for log in logs.iterdir():
        os.utime(log, (old, old))
    watch.main()
    watch.main()    # one message per stall
    assert sent == [("Yolo County, CA: run stalled", "urgent")]
    (logs / "CA_yolo.log").write_text("  600/66,058\n", encoding="utf-8")
    watch.main()
    assert sent[-1] == ("Yolo County, CA: run active again", "default")


def year_parcel(apn, year, ours, theirs):
    keys = ("land_assessed_value", "improvement_assessed_value", "other_assessed_value", "exemptions")
    return {"apn": apn, "year": year, "ours": dict(zip(keys, ours)), "theirs": dict(zip(keys, theirs))}


def test_year_check_same_year_and_prior_year_factor():
    from parcelroll import yearcheck
    assert not yearcheck.active(get_county("CA/contra_costa")) and yearcheck.problems(get_county("CA/contra_costa")) == []
    c = get_county("CA/contra_costa", 2027)    # checks start with the 2027 roll
    match = [year_parcel(f"{i}", 2027, (1000 + i, 5000, 0, 7000), (1000 + i, 5000, 0, 7000)) for i in range(9)]
    out = yearcheck.write(c, match + [year_parcel("9", 2027, (1, 2, 0, 0), (3, 4, 0, 0))])    # 1 of 10 differs: allowed
    assert out["stage"] == "same_year" and out["differ"] == 1 and out["problems"] == ["year check: 10 of 30 parcels checked"]
    many = [year_parcel(f"{i}", 2027, (100, 200, 0, 0), (100, 200, 0, 0)) for i in range(26)] + [
        year_parcel(f"x{i}", 2027, (1, 2, 0, 0), (3, 4, 0, 0)) for i in range(4)]
    assert yearcheck.write(c, many)["problems"][0].startswith("year check: values differ from the 2027 records on 4 of 30")

    grown = [year_parcel(f"{i}", 2026, (round(100000 * 1.02) + i * 102, 204000, 0, 7000), (100000 + i * 100, 200000, 0, 7000))
             for i in range(25)]
    sold = [year_parcel(f"s{i}", 2026, (300000, 500000, 0, 0), (90000, 100000, 0, 0)) for i in range(5)]
    out = yearcheck.write(c, grown + sold)    # new roll, bills not out: most parcels at 2026 x 1.02
    assert (out["stage"], out["factor"], out["at_factor"], out["passed"]) == ("prior_year_factor", 1.02, 25, True)
    old = [year_parcel(f"{i}", 2026, (100000, 200000, 0, 7000), (100000, 200000, 0, 7000)) for i in range(30)]
    assert "still holds the 2026 roll" in yearcheck.write(c, old)["problems"][0]
    mixed = [year_parcel(f"{i}", 2026, (100000 + i * 7919, 200000, 0, 0), (100000, 200000, 0, 0)) for i in range(30)]
    assert "not shown to be the 2027 roll" in yearcheck.write(c, mixed)["problems"][0]
    assert yearcheck.problems(c) == yearcheck.write(c, mixed)["problems"]


def test_megabyte_bill_values():
    from scrapers.CA.megabyte import bill_values
    page = ('<span id="ASMT">001-011-005-000</span><span id="FiscalYearFrom">2026</span>'
            '<span id="BilMarketLandValue">$120,000</span><span id="BilStructuralImprValue">300,000</span>'
            '<span id="BilGrowingImprValue">5,000</span><span id="BilFixedImprValue">1,000</span>'
            '<span id="BilPersonalPropValue"></span><span id="BilledExemptionAmt1">-7,000</span>')
    assert bill_values(page, "001011005000") == {"year": 2026, "land_assessed_value": 120000, "improvement_assessed_value": 305000,
                                                 "other_assessed_value": 1000, "exemptions": 7000}
    assert bill_values(page, "001011006000") is None and bill_values("<title>Error Page</title>", "001011005000") is None


def test_contra_costa_parser_and_tax_portal():
    c = get_county("CA/contra_costa")
    base = dict.fromkeys(["S_STR_NBR", "full_address_display", "TOT_AREA", "ACREAGE", "XMP_CODE1", "XMP_AMT1", "XMP_CODE2",
                          "XMP_AMT2", "YR_HS_BLT", "YR_BUILT", "TLA", "BLDG_SQFT", "PER_PRPTY", "Description", "TRA"])
    rows = [{**base, "OBJECTID": 1, "APN": "510081048", "parcel_dashes": "510-081-048", "S_STR_NBR": "5084",
             "full_address_display": "5084 COLUMBIA AVE, RICHMOND", "lat": 37.95, "lon": -122.33, "TOT_AREA": 6300,
             "USE_CODE": 11, "Description": "Single Family", "TRA": "08063", "LAND_VALUE": 24619, "IMP_VAL": 101128,
             "PER_PRPTY": 0, "XMP_CODE1": "HO", "XMP_AMT1": 7000, "XMP_AMT2": 0, "YR_HS_BLT": "1977", "TLA": "1415"},
            {**base, "OBJECTID": 2, "APN": "189170009", "parcel_dashes": "189-170-009", "lat": 53.1, "lon": -171.2,
             "ACREAGE": 1.5, "USE_CODE": 29, "LAND_VALUE": 1000000, "IMP_VAL": 2000000, "PER_PRPTY": 5000,
             "XMP_CODE1": "HO", "XMP_AMT1": 14000, "XMP_CODE2": "DV", "XMP_AMT2": 65708, "YR_BUILT": "1985", "BLDG_SQFT": 9000},
            {**base, "OBJECTID": 3, "APN": "147400xxx", "parcel_dashes": None, "lat": None, "lon": None, "USE_CODE": None,
             "LAND_VALUE": None, "IMP_VAL": None},
            {**base, "OBJECTID": 4, "APN": "510081048", "parcel_dashes": "510-081-048", "lat": 37.95, "lon": -122.33,
             "USE_CODE": 11, "LAND_VALUE": None, "IMP_VAL": None, "YR_HS_BLT": "149"}]    # duplicate polygon without values
    pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / "raw.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = {r["apn"]: r for r in read(c.curated("assessments"))}
    assert set(p) == {"510081048", "189170009"} and p["510081048"]["address"] == "5084 COLUMBIA AVE, RICHMOND"
    assert (p["510081048"]["lot_sqft"], p["189170009"]["lot_sqft"], p["189170009"]["lat"], p["189170009"]["address"]) == (6300, 65340, None, None)
    h, m = a["510081048"], a["189170009"]
    assert (h["total_assessed_value"], h["homeowner_exemption"], h["total_taxable_value"]) == (125747, 7000, 118747)
    assert (m["other_assessed_value"], m["homeowner_exemption"], m["other_exemption"]) == (5000, 14000, 65708)
    assert not c.curated("characteristics").exists()

    class Response:
        def __init__(self, status, body=None):
            self.status_code, self.body = status, body
        def raise_for_status(self):
            assert self.status_code == 200
        def json(self):
            return self.body

    class Session:
        def get(self, url, params, timeout):
            if params["apn"] == "560270011":
                return Response(404)
            return Response(200, {"assessment": {"assessmentYear": "2026-2027", "land": "24,619.00", "improvements": "101,128.00",
                                                 "personalProperty": "0.00", "homeownerExemption": "7,000.00", "otherExemptions": "0.00"}})
    lookup = c.module("scraper").year_values
    assert lookup(c, Session(), "510081048") == {"year": 2026, "land_assessed_value": 24619, "improvement_assessed_value": 101128,
                                                 "other_assessed_value": 0, "exemptions": 7000}
    assert lookup(c, Session(), "560270011") is None


def test_fresno_parser_and_lookup():
    c = get_county("CA/fresno")
    base = dict.fromkeys(["SITEADDRESS1", "SITEADDRESS2", "LOT_AREA", "USE_PRIMARY", "TAX_AREA_CODE", "ASSESS_LAND_VAL",
                          "ASSESS_IMP_VAL", "PERS_PROP_VAL", "HOMEOWNER_EXEMP"])
    rows = [{**base, "OBJECTID": 1, "APN": "00105023", "SITEADDRESS1": "42817  MINT RD ", "SITEADDRESS2": "DOS PALOS 93620 ",
             "LATITUDE": 37.02, "LONGITUDE": -120.56, "LOT_AREA": 1.36, "USE_PRIMARY": "S01", "TAX_AREA_CODE": "064001",
             "ASSESS_LAND_VAL": 7147, "ASSESS_IMP_VAL": 143084, "PERS_PROP_VAL": 0, "HOMEOWNER_EXEMP": 7000},
            {**base, "OBJECTID": 2, "APN": "00105023", "LATITUDE": 37.02, "LONGITUDE": -120.56},    # second polygon, no values
            {**base, "OBJECTID": 3, "APN": "00105006S", "SITEADDRESS1": "", "LATITUDE": 37.0, "LONGITUDE": -120.5,
             "ASSESS_LAND_VAL": 315766, "ASSESS_IMP_VAL": 0, "PERS_PROP_VAL": 49280},
            {**base, "OBJECTID": 4, "APN": "00737X0A", "LATITUDE": 36.9, "LONGITUDE": -120.4}]    # road placeholder
    pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / "raw.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = {r["apn"]: r for r in read(c.curated("assessments"))}
    assert set(p) == set(a) == {"00105023", "00105006S"}
    assert (p["00105023"]["address"], p["00105023"]["apn_source"], p["00105023"]["lot_sqft"]) == ("42817 MINT RD DOS PALOS 93620", "001-050-23", 59242)
    assert p["00105006S"]["address"] is None and p["00105006S"]["apn_source"] == "001-050-06S"
    assert (a["00105023"]["total_assessed_value"], a["00105023"]["homeowner_exemption"]) == (150231, 7000)
    assert (a["00105006S"]["total_assessed_value"], a["00105006S"]["other_assessed_value"]) == (365046, 49280)
    lookup = c.module("scraper").lookup_values
    prop8 = ("<td>Land:</td><td>60,000</td><td>90,596</td><td>Imps/TFI:</td><td>260,000</td><td>264,835</td>"
             "<td>Personal Property:</td><td>0</td><td>0</td><td>Mobile Home:</td><td>1,500</td><td>0</td>"
             "Lien Date Value as of January 1, 2026 for the 2026-2027 tax year. <td>Homeowner's Exemption Value:</td><td>7,000</td>")
    assert lookup(prop8) == {"year": 2026, "land_assessed_value": 60000, "improvement_assessed_value": 260000,
                             "other_assessed_value": 1500, "exemptions": 7000}
    assert lookup("No Results Found") is None


def test_ventura_parser_and_search():
    c = get_county("CA/ventura")
    base = dict.fromkeys(["SITUS", "ACREAGE", "TRA", "NGH", "L_V", "I_V"])
    rows = [{**base, "OBJECTID": 1, "APN10": "0010200035", "APN_SUFFIX": "5", "SITUS": "31046  MARICOPA", "ACREAGE": "80.0000",
             "TRA": "51001", "NGH": "0301", "L_V": "138014", "I_V": "356182", "lat": 34.7, "lon": -119.3},
            {**base, "OBJECTID": 2, "APN10": "0010200035", "APN_SUFFIX": "5", "lat": 34.7, "lon": -119.3},    # second polygon
            {**base, "OBJECTID": 3, "APN10": "0900272185", "APN_SUFFIX": "5", "ACREAGE": "0.0000", "L_V": "188968", "I_V": "0",
             "lat": 34.2, "lon": -119.1},
            {**base, "OBJECTID": 4, "APN10": "0000000000", "APN_SUFFIX": None, "lat": None, "lon": None}]    # placeholder
    pq.write_table(pa.Table.from_pylist(rows), c.raw_dir / "raw.parquet")
    c.module("parser").run(c)
    p = {r["apn"]: r for r in read(c.curated("parcels"))}
    a = {r["apn"]: r for r in read(c.curated("assessments"))}
    assert set(p) == set(a) == {"0010200035", "0900272185"}
    h = p["0010200035"]
    assert (h["apn_source"], h["address"], h["lot_sqft"], h["neighborhood"]) == ("001-0-200-035", "31046 MARICOPA", 3484800, "0301")
    assert p["0900272185"]["lot_sqft"] is None and a["0900272185"]["total_assessed_value"] == 188968
    assert a["0010200035"]["total_assessed_value"] == 494196
    page = ("Value data is as of January 1, 2026 | Characteristic data is as of December 3, 2026 ... <td>Land Value</td>"
            "<td>138,014</td><td>Improvement Value</td><td>356,182</td><td>Exemptions</td><td>- 7,000</td>")
    assert c.module("scraper").search_values(page) == {"year": 2026, "land_assessed_value": 138014, "improvement_assessed_value": 356182,
                                                      "other_assessed_value": 0, "exemptions": 0}
    assert c.module("scraper").search_values("Enter the APN or address below") is None


def test_ventura_pages_fetch_statuses(monkeypatch):
    c = get_county("CA/ventura")
    pages = c.module("pages")
    calls = []

    class Response:
        def __init__(self, status, text):
            self.status_code, self.text = status, text

    class Session:
        form_token = None
        def get(self, url, timeout):
            calls.append("token")
            return Response(200, '<input type="hidden" name="token" value="abc">')
        def post(self, url, timeout, data):
            calls.append(data["apn"])
            if data["apn"] == "0000000001":
                return Response(429, "Too many requests")
            if data["apn"] == "0000000002":
                return Response(200, "<main>Submit No results found We didn't find any parcels</main>")
            if data["apn"] == "0000000003" and calls.count("0000000003") == 1:
                return Response(200, "<main>Submit Have Questions?</main>")    # expired token: form only
            return Response(200, "<main><p>Value data is as of January 1, 2026</p><td>Land Value</td><td>138,014</td></main>")

    got = {}
    monkeypatch.setattr(pages, "scrape_parcels", lambda county, apns, fetch, new_session, limit, name: got.update(
        {a: fetch(new_session_obj, a) for a in apns}, name=name))
    new_session_obj = Session()
    monkeypatch.setattr(pages, "parcel_list", lambda county: ["0000000001", "0000000002", "0000000003"])
    pages.run(c)
    assert got["name"] == "pages" and got["0000000001"][0] == "blocked" and got["0000000002"][0] == "no_data"
    assert got["0000000003"][0] == "ok" and got["0000000003"][1].startswith("Value data is as of")
    assert calls.count("token") == 2    # first token, then a new one after the expired form


def test_year_preflight(monkeypatch):
    import types
    from parcelroll import yearcheck
    c = get_county("CA/sonoma", 2027)
    fake = lambda **f: monkeypatch.setattr(type(c), "module", lambda self, name: types.SimpleNamespace(**f))
    fake(source_years=lambda county: {2023, 2024, 2025, 2026})
    assert yearcheck.preflight(c) == (False, "source shows roll year ... 2024, 2025, 2026")
    fake(source_years=lambda county: {2026, 2027})
    assert yearcheck.preflight(c)[0] is True
    fake(source_years=lambda county: 1 / 0)
    assert yearcheck.preflight(c)[0] is None    # could not run: the scrape goes ahead
    fake()
    assert yearcheck.preflight(c)[0] is None    # no pre-scrape check for this county
    monkeypatch.setattr(yearcheck.time, "sleep", lambda s: None)
    old = lambda county, s, apn: {"year": 2026, "land_assessed_value": 100000.0, "improvement_assessed_value": 200000.0,
                                   "other_assessed_value": 0.0, "exemptions": 7000.0}
    fake(parcel_list=lambda county: [f"{i:012d}" for i in range(50)], year_values=old,
         current_values=lambda county, s, apn: {k: v for k, v in old(county, s, apn).items() if k != "year"})
    passed, message = yearcheck.preflight(c)    # print view still equals last year's bill: the 2027 roll is not out
    assert passed is False and "still holds the 2026 roll" in message
    fake(parcel_list=lambda county: [f"{i:012d}" for i in range(50)], year_values=old,
         current_values=lambda county, s, apn: {"land_assessed_value": 102000.0, "improvement_assessed_value": 204000.0,
                                                "other_assessed_value": 0.0, "exemptions": 7000.0})
    assert yearcheck.preflight(c)[0] is True    # every parcel at 2026 x 1.02
