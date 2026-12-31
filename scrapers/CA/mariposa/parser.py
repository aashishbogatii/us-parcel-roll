"""Mariposa raw tables (Assessor ArcGIS service) -> curated parcels, assessments, characteristics, sales."""

import duckdb

from parcelroll import schema


def run(county):
    con = duckdb.connect()
    for name in county.get("layers"):
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{(county.raw_dir / f'{name}.parquet').as_posix()}')")
    num = lambda col: f"try_cast(nullif(trim({col}), '') AS DOUBLE)"
    text = lambda col: f"nullif(nullif(trim({col}), ''), 'n/a')"
    fips = county.county_fips

    parcels = con.sql(f"""
        SELECT t.Asmt AS apn, '{fips}' AS county_fips,
               CASE WHEN s.AddressFull NOT LIKE '%UNASSIGNED%' THEN {text('s.AddressFull')} END AS address,
               p.lat, p.lon,
               round(nullif({num('t.Acres')}, 0) * 43560) AS lot_sqft,
               {text('t.TRA')} AS tax_rate_area
        FROM tax_roll t
        LEFT JOIN (SELECT APN, any_value(lat) AS lat, any_value(lon) AS lon FROM parcels GROUP BY APN) p ON p.APN = t.Asmt
        LEFT JOIN (SELECT * FROM situs QUALIFY row_number() OVER (PARTITION BY Asmt ORDER BY try_cast(Sequence AS INT), OBJECTID) = 1) s
               USING (Asmt)
        ORDER BY apn""").to_arrow_table()

    # Exemption applied = cap (MaximumAmt x ExemptionPct; 999999999 = full) limited to the assessed value.
    assessments = con.sql(f"""
        WITH v AS (SELECT Asmt, {num('Land')} AS land, {num('Structure')} AS structure,
                          coalesce({num('Land')}, 0) + coalesce({num('Structure')}, 0) AS total FROM tax_roll),
        e AS (SELECT e.Asmt, ExemptionCode = 'E01' AS hox,
                     least({num('MaximumAmt')} * coalesce({num('ExemptionPct')}, 1), v.total) AS amount
              FROM exemptions e JOIN v USING (Asmt) WHERE AsmtStatus = 'A'),
        x AS (SELECT Asmt, sum(amount) FILTER (hox) AS hox, sum(amount) FILTER (NOT hox) AS other FROM e GROUP BY Asmt)
        SELECT Asmt AS apn, '{fips}' AS county_fips, land AS land_assessed_value, structure AS improvement_assessed_value,
               total AS total_assessed_value, coalesce(x.hox, 0) AS homeowner_exemption, coalesce(x.other, 0) AS other_exemption,
               greatest(total - coalesce(x.hox, 0) - coalesce(x.other, 0), 0) AS total_taxable_value
        FROM v LEFT JOIN x USING (Asmt)
        ORDER BY apn""").to_arrow_table()

    cooling = " || ', ' || ".join(f"coalesce({text(c)}, '')" for c in
                                   ("CoolingCentralAC", "CoolingEvaporative", "CoolingRoomWall", "CoolingWindow"))
    characteristics = con.sql(f"""
        SELECT Asmt AS apn, '{fips}' AS county_fips,
               row_number() OVER (PARTITION BY Asmt ORDER BY try_cast(BldgSeqNum AS INT), OBJECTID) AS building_number,
               nullif(try_cast({num('YearBuilt')} AS INT), 0) AS year_built,
               nullif(try_cast({num('EffectiveYear')} AS INT), 0) AS effective_year,
               CASE WHEN {num('BedRooms')} > 0 THEN nullif({num('BuildingSize')}, 0) END AS living_area_sqft,
               CASE WHEN coalesce({num('BedRooms')}, 0) = 0 THEN nullif({num('BuildingSize')}, 0) END AS building_sqft,
               CASE WHEN {num('BedRooms')} > 0 THEN {num('BedRooms')} END AS bedrooms,
               CASE WHEN {num('BedRooms')} > 0 AND coalesce({num('BathRooms')}, 0) + coalesce({num('HalfBaths')}, 0) > 0
                    THEN coalesce({num('BathRooms')}, 0) + 0.5 * coalesce({num('HalfBaths')}, 0) END AS bathrooms,
               nullif(try_cast({num('UnitsCnt')} AS INT), 0) AS units,
               nullif({num('StoriesCnt')}, 0) AS stories,
               nullif(try_cast({num('TotalRooms')} AS INT), 0) AS total_rooms,
               {text('QualityClass')} AS grade,
               {text('Heating')} AS heating,
               nullif(regexp_replace(regexp_replace({cooling}, '(, )+', ', ', 'g'), '^, |, $', '', 'g'), '') AS cooling,
               nullif(coalesce({num('AttachGarageSF')}, 0) + coalesce({num('DetachGarageSF')}, 0), 0) AS garage_sqft,
               nullif({num('CarportSF')}, 0) AS carport_sqft,
               coalesce({text('PoolSpa')} NOT IN ('0', 'S'), false) AS pool
        FROM characteristics
        WHERE BldgSeqNum IS NOT NULL AND Asmt IN (SELECT Asmt FROM tax_roll)
        ORDER BY apn, building_number""").to_arrow_table()

    since = county.get("sales_since")
    sales = con.sql(f"""
        WITH s AS (SELECT Asmt, IsGroupSale, trim(DocNum) AS doc, SaleDate, {num('ConfirmedSalesPrice')} AS price,
                          (DATE '1970-01-01' + to_milliseconds(SaleDate))::DATE AS sale_date FROM sales),
        deal AS (SELECT doc, SaleDate, count(*) AS n FROM s WHERE price > 0 GROUP BY ALL)
        SELECT Asmt AS apn, '{fips}' AS county_fips, sale_date, price AS sale_price, doc AS document_number,
               CASE WHEN IsGroupSale = '0' THEN 1 WHEN deal.n > 1 THEN deal.n END AS num_parcels
        FROM s JOIN deal USING (doc, SaleDate)
        WHERE price >= 100 AND sale_date >= DATE '{since}-01-01' AND sale_date <= current_date
              AND Asmt IN (SELECT Asmt FROM tax_roll)
        ORDER BY apn, sale_date""").to_arrow_table()

    for name, s, table in (("parcels", schema.PARCELS, parcels), ("assessments", schema.ASSESSMENTS, assessments),
                           ("characteristics", schema.CHARACTERISTICS, characteristics), ("sales", schema.SALES, sales)):
        schema.write(table, s, county.curated(name))
