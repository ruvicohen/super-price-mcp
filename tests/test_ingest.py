import os
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from pricemap.ingest.parse import file_timestamp, parse_price_file, parse_stores_file
from pricemap.ingest.run import file_regex, ingest_chain, pick_latest

FIX = Path(__file__).parent / "fixtures"


def test_parse_shufersal_prices():
    parsed = parse_price_file(FIX / "Shufersal/PriceFull7290027600007-001-202612190200.xml")
    assert parsed.chain_id == "7290027600007"
    assert parsed.store_id == 1
    codes = {r.item_code: r for r in parsed.items}
    assert codes["7290004131074"].price == Decimal("6.90")
    assert codes["7290004131074"].item_name == "חלב טרה 3% 1 ליטר"
    assert codes["123"].is_weighted is True  # leading zeros stripped
    assert codes["7290000066318"].unit_price == Decimal("6.50")


def test_parse_ramilevy_prices_itemnm_alias():
    parsed = parse_price_file(FIX / "RamiLevy/PriceFull7290058140886-039-202612190300.xml")
    assert parsed.store_id == 39
    assert parsed.items[0].item_name == "חלב טרה 3% 1 ליטר"


def test_parse_stores_both_formats():
    chain, name, stores = parse_stores_file(FIX / "Shufersal/Stores7290027600007-000-202612190201.xml")
    assert chain == "7290027600007" and name == "שופרסל"
    assert {s.store_id for s in stores} == {1, 45}
    assert stores[0].sub_chain == "שופרסל שלי"

    chain, name, stores = parse_stores_file(FIX / "RamiLevy/Stores7290058140886-000-202612190300.xml")
    assert chain == "7290058140886" and name == "רמי לוי"
    assert [s.city for s in stores] == ["ירושלים", "מודיעין"]
    assert stores[1].sub_chain == "רמי לוי שיווק השקמה"


def test_pick_latest_and_timestamp():
    stores_file, prices = pick_latest(FIX / "Shufersal")
    assert stores_file.name.startswith("Stores")
    assert prices[1].name.endswith("202612190200.xml")
    assert file_timestamp("PriceFull7290027600007-001-202612190200.xml") == "20261219020000"
    assert file_timestamp("PriceFull7290027600007-001-027-20261219-030000.xml") == "20261219030000"


def test_file_regex():
    import re

    assert file_regex([]) == r"(?i)^stores?"
    rx = re.compile(file_regex([1, 39]))
    assert rx.search("PriceFull7290058140886-039-202612190300.gz")
    assert rx.search("Stores7290058140886-000-202612190300.gz")
    assert not rx.search("PriceFull7290058140886-139-202612190300.gz")
    assert rx.search("PriceFull7290027600007-001-039-20261219-030000.gz")
    assert not rx.search("PriceFull7290027600007-001-027-20261219-030000.gz")
    assert file_regex("all") is None


def test_store_id_from_name():
    from pricemap.ingest.run import store_id_from_name

    assert store_id_from_name("PriceFull7290027600007-001-027-20261219-030000.xml") == 27
    assert store_id_from_name("PriceFull7290058140886-039-202612190300.xml") == 39


@pytest.mark.skipif(not os.environ.get("TEST_DATABASE_URL"), reason="needs TEST_DATABASE_URL")
def test_load_and_history(monkeypatch):
    import psycopg

    from pricemap.db import SCHEMA

    url = os.environ["TEST_DATABASE_URL"]
    monkeypatch.setenv("DATABASE_URL", url)
    with psycopg.connect(url) as conn:
        conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.execute(SCHEMA)
        conn.commit()

        s = ingest_chain(conn, "SHUFERSAL", [1], FIX / "Shufersal", date(2026, 12, 19))
        assert s["stores"] == 2 and s["prices"] == 3 and s["changes"] == 3
        # Same prices next day: no new history rows.
        s = ingest_chain(conn, "SHUFERSAL", [1], FIX / "Shufersal", date(2026, 12, 20))
        assert s["changes"] == 0
        conn.execute("UPDATE prices SET price = 9.99 WHERE item_code = '7290004131074'")
        conn.commit()
        s = ingest_chain(conn, "SHUFERSAL", [1], FIX / "Shufersal", date(2026, 12, 21))
        assert s["changes"] == 1
        ingest_chain(conn, "RAMI_LEVY", [39], FIX / "RamiLevy", date(2026, 12, 21))
        tracked = conn.execute("SELECT count(*) FROM stores WHERE tracked").fetchone()[0]
        assert tracked == 2


def test_city_name_from_cbs_code():
    from pricemap.ingest.run import city_name

    assert city_name("5000") == "תל אביב - יפו"
    assert city_name("ירושלים") == "ירושלים"
    assert city_name("99999") == "99999"


def test_parse_real_shufersal_2026_format():
    # Trimmed from a real Shufersal file: ChainID/StoreID casing, PriceUpdateTime, BOM.
    parsed = parse_price_file(FIX / "Shufersal2026/PriceFull7290027600007-001-001-20261219-030000.xml")
    assert parsed.chain_id == "7290027600007" and parsed.store_id == 1
    item = parsed.items[0]
    assert item.item_code == "10900302814" and item.price == Decimal("10.00")
    assert item.manufacturer == "ריינולדס"
    assert item.price_updated_at.year == 2025
