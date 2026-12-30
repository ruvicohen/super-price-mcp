import os
from datetime import date
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    not os.environ.get("TEST_DATABASE_URL"), reason="needs TEST_DATABASE_URL"
)
FIX = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="module")
def loaded():
    import psycopg

    from pricemap.db import SCHEMA
    from pricemap.ingest.run import ingest_chain

    url = os.environ["TEST_DATABASE_URL"]
    os.environ["DATABASE_URL"] = url
    with psycopg.connect(url) as conn:
        conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.execute(SCHEMA)
        conn.commit()
        ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date.today())
        ingest_chain(conn, "RAMI_LEVY", FIX / "RamiLevy", date.today())
    from pricemap.server import app

    return app


def test_tools(loaded):
    app = loaded
    assert {c["scraper"] for c in app.list_chains()} == {"SHUFERSAL", "RAMI_LEVY"}
    assert len(app.find_stores(city="ירושלים")) == 2
    assert len(app.find_stores(chain="SHUFERSAL")) == 2
    assert len(app.find_stores(chain="יש חסד")) == 2  # a common name of the chain
    for spelling in ("רשת שופרסל", "shufersal", "שופרסאל", "שופר-סל"):
        assert len(app.find_stores(chain=spelling)) == 2, spelling
    for spelling in ("מעיין 2000", "מעין אלפיים", "maayan", "מעיין-אלפיים", "מעין 2000", "מעיים אלפיים",
                     "סופר מעיין"):
        assert app._chains_named(spelling) == ["MAAYAN_2000"], spelling
    assert app._chains_named("קיטי") == ["MESHMAT_YOSEF_1", "MESHMAT_YOSEF_2"]
    assert "RAMI_LEVY" not in app._chains_named("רמי לוי שופרסל")

    found = app.search_products("חלב טרה")
    assert found[0]["item_code"] == "7290004131074"
    assert found[0]["min_price"] == 6.5 and found[0]["stores"] == 2 and found[0]["chains"] == 2
    assert app.search_products("7290004131074")[0]["max_price"] == 6.9

    prices = app.get_prices(["7290004131074"])
    assert [p["chain_name"] for p in prices] == ["רמי לוי", "שופרסל"]
    assert len(app.get_prices(["7290004131074"], city="מודיעין")) == 1

    assert app.get_price_history("7290004131074") == []  # no change yet

    app.add_to_watchlist("7290004131074", "חלב")
    watch = app.get_watchlist()
    assert watch[0]["min_price"] == 6.5 and watch[0]["cheapest_at"].startswith("רמי לוי")
    app.remove_from_watchlist("7290004131074")
    assert app.get_watchlist() == []

    cmp = app.compare_chains(["7290004131074"])
    assert [(r["chain_name"], r["min_price"]) for r in cmp] == [("רמי לוי", 6.5), ("שופרסל", 6.9)]

    found = app.find_products("החלב")  # prefix ה dropped
    assert found["match"] == "exact" and found["count"] == 2
    assert {r["item_code"] for r in found["results"]} == {"7290004131074"}
    assert {r["chain_name"] for r in found["results"]} == {"שופרסל", "רמי לוי"}
    assert "Only 2 rows" in found["hint"]
    assert app.find_products("טרה")["results"]  # manufacturer matches too
    local = app.find_products("חלב", city="מודיעין")["results"]
    assert local and all(r["cheapest_store"] for r in local)
    none = app.find_products("אין-כזה")
    assert none["results"] == [] and none["match"] == "none" and "add_alias" in none["hint"]
    # alternatives with |
    both = app.find_products("במבה | עגבניות")["results"]
    assert {r["item_name"] for r in both} >= {"במבה אסם 80 גרם", "עגבניות"}
    # fuzzy: a typo still finds similar names
    fuzzy = app.find_products("עגבנייות")
    assert fuzzy["match"] == "fuzzy" and fuzzy["results"][0]["item_name"] == "עגבניות"
    # aliases: seeded, added, used, removed
    assert app.list_aliases("אקסל")
    assert app.find_products("ביסלי")["match"] == "none"
    app.add_alias("ביסלי", "במבה")
    aliased = app.find_products("ביסלי")
    assert aliased["searched"] == ["ביסלי/יסלי/במבה"]  # as typed, without prefix, alias and aliased["results"]
    assert app.find_products("הביסלי")["results"]  # alias of the word without its prefix
    assert app.get_promotions(query_text="ביסלי", include_coupons=True)
    assert app.remove_alias("ביסלי", "במבה")["removed"] == 2
    assert app.find_products("ביסלי")["results"] == []

    basket = app.compare_basket(["2*חלב", "במבה | ביסלי", "אין-כזה"], chain="SHUFERSAL")
    assert basket["not_found"] == ["אין-כזה"] and basket["full_baskets"] == []
    assert basket["partial_baskets"][0]["missing"] == ["אין-כזה"]
    assert basket["partial_baskets"][0]["total_of_found"] == 2 * 6.9 + 5.2
    basket = app.compare_basket(["2*חלב", "במבה -שוקולד"], chain="SHUFERSAL")
    assert len(basket["full_baskets"]) == 1
    top = basket["full_baskets"][0]
    assert top["lines"][0]["qty"] == 2 and top["total"] == round(sum(l["line_total"] for l in top["lines"]), 2)
    assert app.compare_basket(["7290004131074"], chain="SHUFERSAL")["full_baskets"]
    # size: the milk is 1 liter, so "חלב 1 ליטר" matches and "חלב 2 ליטר" does not
    sized = app.compare_basket(["חלב 1 ליטר"], chain="SHUFERSAL")
    assert sized["line_sizes"][0]["size"] == 1000
    line = sized["full_baskets"][0]["lines"][0]
    assert line["size"] == 1000 and line["price_per_liter_or_kg"] == 6.9
    other = app.compare_basket(["חלב 2 ליטר"], chain="SHUFERSAL")
    assert other["full_baskets"] == [] and other["partial_baskets"][0]["other_sizes"] == ["חלב 2 ליטר"]
    assert app.compare_basket(["חלב"], chain="SHUFERSAL")["line_sizes"][0]["size"] == 1000
    assert app.find_products("במבה")["results"][0]["size"] == 80
    assert app.find_products("חלב -טרה")["results"] == []
    assert app.find_products("חלב")["results"][0]["fit"] == 0
    assert app.find_products("ליטר")["results"][0]["fit"] == 1

    store = app.get_store_prices("SHUFERSAL", 1, "במבה")
    assert store[0]["price"] == 5.2 and len(store) == 1

    promos = app.get_promotions(item_codes=["7290004131074"])
    assert {p["chain_name"] for p in promos} == {"שופרסל", "רמי לוי"}
    shufersal = next(p for p in promos if p["chain_name"] == "שופרסל")
    assert shufersal["discounted_price"] == 12.0 and shufersal["regular_min_price"] == 6.9
    assert shufersal["regular_price"] == 6.9 and shufersal["percent_off"] == 13.0
    best = app.get_promotions(chain="SHUFERSAL", sort_by="discount", min_percent_off=10)
    assert [p["percent_off"] for p in best] == [13.0]
    assert app.get_promotions(chain="SHUFERSAL", min_percent_off=50) == []
    assert len(app.get_promotions(item_codes=["7290004131074"], include_club_only=False)) == 1
    assert app.get_promotions(query_text="במבה") == []  # only a coupon, hidden by default
    assert len(app.get_promotions(query_text="במבה", include_coupons=True)) == 1
    assert len(app.get_promotions(query_text="חלב", city="מודיעין")) == 1

    assert app.get_price_drops() == []

    status = app.data_status()
    assert status["totals"]["store_prices"] == 4 and status["totals"]["chains"] == 2


def test_seed_stores_when_chain_publishes_none(tmp_path):
    import shutil

    from pricemap.ingest.run import ingest_chain

    for f in (FIX / "RamiLevy").iterdir():
        if not f.name.startswith("Stores"):
            shutil.copy(f, tmp_path / f.name)
    summary = ingest_chain(None, "RAMI_LEVY", tmp_path, date.today())
    assert summary["stores"] > 60  # the saved list of Rami Levy stores


def test_store_city_from_name():
    from pricemap.ingest.run import store_city

    assert store_city("לא רשום", "משנת יוסף חריש", "ספיר 1") == "חריש"
    assert store_city(None, "סניף תל אביב", None) == "תל אביב - יפו"
    assert store_city("3000", "x", None) == "ירושלים"


def test_schema_skips_and_does_not_wait(loaded):
    """init_schema runs SCHEMA only when it changed, and gives up on a lock
    instead of queueing every other query behind it."""
    import psycopg
    from pricemap import db

    url = os.environ["TEST_DATABASE_URL"]
    with psycopg.connect(url) as conn:
        assert db.init_schema(conn)
    with psycopg.connect(url) as holder, psycopg.connect(url) as conn:
        holder.execute("LOCK TABLE products IN ROW EXCLUSIVE MODE")  # like an ingest
        assert db.init_schema(conn)  # unchanged schema: nothing to lock
        conn.execute("UPDATE schema_version SET version = 'old'")
        conn.commit()
        assert not db.init_schema(conn, tries=1)  # gives up after 5 s
        holder.rollback()
        assert db.init_schema(conn, tries=1)
