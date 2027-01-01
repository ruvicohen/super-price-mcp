import os
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from pricemap.ingest.parse import file_timestamp, parse_price_file, parse_stores_file
from pricemap.ingest.run import ingest_chain, pick_latest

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


def test_store_id_from_name():
    from pricemap.ingest.run import store_id_from_name

    assert store_id_from_name("PriceFull7290027600007-001-027-20261219-030000.xml") == 27
    assert store_id_from_name("PriceFull7290058140886-039-202612190300.xml") == 39


def test_merge_carries_over_missing_stores():
    from pricemap.ingest.run import merge

    merged, changed = merge({1: 500, 2: 650}, {1: 500, 2: 600, 3: 700, 4: 800}, carry_stores={3})
    assert merged == {1: 500, 2: 650, 3: 700}  # store 4 sent a file without the item
    assert changed == {2: (600, 650)}
    merged, changed = merge({1: 500}, None, set())
    assert changed == {}  # a first price is not a change


@pytest.mark.skipif(not os.environ.get("TEST_DATABASE_URL"), reason="needs TEST_DATABASE_URL")
def test_load_and_history(tmp_path):
    import shutil

    import psycopg

    from pricemap.db import SCHEMA

    url = os.environ["TEST_DATABASE_URL"]
    with psycopg.connect(url) as conn:
        conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.execute(SCHEMA)
        conn.commit()

        s = ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date(2026, 12, 19))
        assert s["stores"] == 2 and s["products"] == 3 and s["prices"] == 3 and s["changes"] == 0
        # A second run on the same day keeps that day's changes.
        conn.execute("UPDATE products SET prices = '{100}' WHERE item_code = '123'")
        conn.commit()
        ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date(2026, 12, 19))
        assert conn.execute("SELECT store_ids, prices, old_prices FROM price_changes").fetchall() == [
            ([1], [790], [100])
        ]
        ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date(2026, 12, 19))
        assert conn.execute("SELECT old_prices FROM price_changes").fetchone()[0] == [100]
        # Same prices next day: no changes.
        s = ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date(2026, 12, 20))
        assert s["changes"] == 0
        conn.execute("UPDATE products SET prices = '{999}' WHERE item_code = '7290004131074'")
        conn.commit()
        s = ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date(2026, 12, 21))
        assert s["changes"] == 1
        row = conn.execute(
            "SELECT store_ids, prices, min_price FROM products WHERE item_code = '7290004131074'"
        ).fetchone()
        assert row == ([1], [690], Decimal("6.90"))
        assert conn.execute(
            "SELECT prices, old_prices FROM price_changes WHERE changed_on = '2026-12-21'"
        ).fetchone() == ([690], [999])

        # A day without store 1's file keeps its prices (store is still listed).
        only_stores = tmp_path / "Shufersal"
        only_stores.mkdir()
        shutil.copy(FIX / "Shufersal/Stores7290027600007-000-202612190201.xml", only_stores)
        ingest_chain(conn, "SHUFERSAL", only_stores, date(2026, 12, 22))
        assert conn.execute("SELECT count(*) FROM products").fetchone()[0] == 3

        ingest_chain(conn, "RAMI_LEVY", FIX / "RamiLevy", date(2026, 12, 21))
        assert conn.execute("SELECT count(*) FROM products").fetchone()[0] == 4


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


def test_shard_covers_every_chain_once():
    from pricemap.ingest.run import shard

    chains = ["A", "SHUFERSAL", "B", "C", "D", "E"]
    parts = [shard(chains, i, 5) for i in range(5)]
    assert parts[0] == ["SHUFERSAL"]
    assert sorted(sum(parts, [])) == sorted(chains)
    assert shard(chains, 0, 1) == chains


def test_parse_promotions_both_formats():
    from pricemap.ingest.parse import parse_promo_file

    p = parse_promo_file(FIX / "Shufersal/PromoFull7290027600007-001-001-20261219-030000.xml")
    assert p.store_id == 1 and len(p.promotions) == 3
    milk = p.promotions[0]
    assert milk.item_codes == ["7290004131074"] and milk.discounted_price == Decimal("12.00")
    assert milk.min_qty == Decimal("2.00") and milk.discounted_unit_price == Decimal("6.00")
    assert milk.is_club_only is False and milk.is_coupon is False
    assert p.promotions[2].is_coupon is True

    r = parse_promo_file(FIX / "RamiLevy/PromoFull7290058140886-039-202612190300.xml")
    promo = r.promotions[0]
    assert promo.promotion_id == "9001" and promo.discounted_price == Decimal("5.90")
    assert promo.is_club_only is True and promo.ends_at.year == 2099


def test_broken_or_empty_file_keeps_previous_prices(tmp_path):
    from pricemap.ingest.run import pack_chain

    good = FIX / "Shufersal/PriceFull7290027600007-001-202612190200.xml"
    broken = tmp_path / "PriceFull7290027600007-002-202612190200.xml"
    broken.write_bytes(b"")  # cut-off download: "no element found"
    empty = tmp_path / "PriceFull7290027600007-003-202612190200.xml"
    empty.write_text('<?xml version="1.0"?><root><ChainId>7290027600007</ChainId>'
                     '<StoreId>3</StoreId><Items></Items></root>', encoding="utf-8")
    _, packed, seen = pack_chain({1: good, 2: broken, 3: empty})
    assert seen == {1}  # stores 2 and 3 are not "seen", so they keep old prices
    assert packed


def test_numeric_sub_chain_is_none():
    from pricemap.ingest.parse import _sub_chain

    assert _sub_chain("000") is None and _sub_chain(" 1 ") is None
    assert _sub_chain("יש חסד") == "יש חסד"
