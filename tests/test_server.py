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


def test_basket_weaker_match_is_flagged(loaded):
    """A store whose only "ביצים" is "אטריות ביצים" is not ranked with stores
    that sell eggs; it is listed apart for the model to check."""
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chain, stores = conn.execute(
            "SELECT chain_id, array_agg(store_id ORDER BY store_id) FROM stores s "
            "JOIN chains USING (chain_id) WHERE scraper = 'SHUFERSAL' GROUP BY 1").fetchone()
        for code, name, store, agorot in (("111", "ביצים L 12 יח", stores[0], 1590),
                                         ("222", "אטריות ביצים 400 גרם", stores[1], 990)):
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
                "min_price, max_price, stores_count, seen_on) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, 1, current_date)",
                (chain, code, name, [store], [agorot], agorot / 100, agorot / 100))
        conn.commit()
    basket = app.compare_basket(["ביצים"], chain="SHUFERSAL")
    assert [b["lines"][0]["item_name"] for b in basket["full_baskets"]] == ["ביצים L 12 יח"]
    assert basket["baskets_to_check"][0]["check_lines"] == ["ביצים"]
    assert "baskets_to_check" in basket["hint"]
    ls0 = basket["line_sizes"][0]
    assert (ls0.get("sizes_not_compared") or ls0.get("pack_count")) and "NOT compared" in basket["hint"]


@pytest.mark.parametrize("desc,min_qty,dp,shelf,unit", [
    ("חטיף פוף 3 ב10", 3, 3.33, 4.90, 3.333),        # N ב P in the text
    ("ספרינג 3 ב-20ש\"ח", 3, 20, 8.90, 6.667),       # bundle price
    ("כתף בקר 200 גר ב 26", 0.2, 26, 150, 130),       # per kg
    ("קטיף 2.90 אבוקדו", 0.1, 2.90, 12.90, 2.90),     # per kg already
    ("קערית אובלית 3 ב3 ב10", 3, 3.33, 4.90, 3.333),  # the last "N ב P"
    ("קינדר 10ב20", 10, 20, 5, 2),
    ("200ב30 גבינת גאודה", 0.2, 30, 149, 150),         # grams in the text
    ("עוף בגריל קבל 50% הנחה תפוח אדמה", 10, 69, 69, 6.9),  # cut by the 80% cap later
    ("קנה ב-100 קבל", 1, 69, 69, None),               # shelf price: no discount
])
def test_promo_unit_price(loaded, desc, min_qty, dp, shelf, unit):
    import psycopg
    from pricemap.ingest.run import PROMO_UNIT_SQL

    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        got = conn.execute(
            f"SELECT {PROMO_UNIT_SQL} FROM (SELECT %s::text AS description, %s::numeric AS min_qty, "
            "%s::numeric AS discounted_price) pr, (SELECT %s::numeric AS price) med",
            (desc, min_qty, dp, shelf)).fetchone()[0]
    assert (got is None) if unit is None else abs(float(got) - unit) < 0.01


def test_basket_uses_the_barcode_in_other_chains(loaded):
    """A name that starts with the line can still be another product: the
    same barcode's names in other chains decide ("ביצים דק (נודלס)")."""
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chains = dict(conn.execute(
            "SELECT scraper, chain_id FROM chains").fetchall())
        stores = dict(conn.execute(
            "SELECT c.scraper, min(s.store_id) FROM stores s JOIN chains c USING (chain_id) "
            "GROUP BY 1").fetchall())
        rows = [("SHUFERSAL", "7290099900001", "ביצים M 12 יח", 1490),
                ("SHUFERSAL", "7290011587758", "ביצים דק 200 גר' (נודלס)", 590),
                ("RAMI_LEVY", "7290011587758", "אטריות ביצים דקות 200 גרם", 550),
                ("RAMI_LEVY", "7290099900002", "נודלס דק 200 גרם", 500)]
        for scraper, code, name, agorot in rows:
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
                "min_price, max_price, stores_count, seen_on) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, 1, current_date) ON CONFLICT DO NOTHING",
                (chains[scraper], code, name, [stores[scraper]], [agorot], agorot / 100,
                 agorot / 100))
        conn.commit()
    basket = app.compare_basket(["ביצים -L"], chain="SHUFERSAL")
    names = [b["lines"][0]["item_name"] for b in basket["full_baskets"]]
    assert "ביצים דק 200 גר' (נודלס)" not in names and "ביצים M 12 יח" in names


def test_tools_by_caller(loaded):
    import asyncio

    app = loaded

    def names(user):
        token = app.current_user.set(user)
        try:
            return {t.name for t in asyncio.run(app.mcp.list_tools())}
        finally:
            app.current_user.reset(token)

    guest, member, owner = names(app.GUEST), names("someone"), names(app.ADMIN)
    assert len(guest) == 11 and "list_aliases" in guest and "get_watchlist" not in guest
    assert member == guest | app.KEY_TOOLS
    assert owner == member | app.OWNER_TOOLS
    assert not {"search_products", "get_store_prices", "list_chains"} & owner
    assert app.data_status()["chains"]


def test_barcode_names_and_sub_chains(loaded):
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chains = dict(conn.execute("SELECT scraper, chain_id FROM chains").fetchall())
        stores = conn.execute(
            "SELECT store_id FROM stores WHERE chain_id = %s ORDER BY store_id",
            (chains["SHUFERSAL"],)).fetchall()
        conn.execute("UPDATE stores SET sub_chain = 'יש חסד' WHERE chain_id = %s AND store_id = %s",
                     (chains["SHUFERSAL"], stores[0][0]))
        for scraper, name in (("SHUFERSAL", "משקה אנרגיה XL TEN 330 מל"),
                              ("RAMI_LEVY", "אקסל טן פחית")):
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
                "min_price, max_price, stores_count, seen_on) "
                "SELECT chain_id, '7290099955555', %s, array_agg(store_id), "
                "array_agg(700), 7, 7, count(*), current_date FROM stores WHERE chain_id = %s "
                "GROUP BY chain_id", (name, chains[scraper]))
        conn.execute(
            "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
            "min_price, max_price, stores_count, seen_on) "
            "VALUES (%s, '7290099966666', 'נייר טואלט 32 גלילים', %s, %s, 32, 32, 1, current_date)",
            (chains["SHUFERSAL"], [stores[0][0]], [3200]))
        conn.commit()
    app._sub_chains_cache = (None, [])
    found = app.find_products("אקסל")["results"]
    assert {r["chain_name"] for r in found if r["item_code"] == "7290099955555"} == \
        {r["name"] for r in app.list_chains()}  # Shufersal calls it XL
    assert found[0]["price_date"]
    assert len(app.find_stores(chain="יש חסד")) == 1  # the sub-chain only
    rows = app.find_products("אקסל", chain="יש חסד")["results"]
    assert rows and all(r["sub_chains"] == ["יש חסד"] for r in rows)
    assert len(app.find_stores(chain="שופרסל")) == 1  # יש חסד is a chain of its own
    assert "יש חסד" in {r["chain_name"] for r in app.find_stores()}
    names = {r["name"] for r in app.list_chains()}
    assert "יש חסד" in names
    by_chain = {r["chain_name"] for r in app.find_products("אקסל")["results"]}
    assert "יש חסד" in by_chain


def test_sizes_with_double_quote_units(loaded):
    import psycopg

    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        got = [conn.execute("SELECT item_size(%s, %s::numeric, %s)", args).fetchone()[0]
               for args in (("XL TEN", 250, "מ''ל"), ("XL 330 מ''ל", None, None),
                            ("במבה", 80, "גרמים"), ("אורז 1 ק''ג", None, None))]
    assert [float(g) for g in got] == [250, 330, 80, 1000]


def test_short_latin_word_is_a_whole_word(loaded):
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chain = conn.execute("SELECT chain_id FROM chains WHERE scraper = 'SHUFERSAL'").fetchone()[0]
        store = conn.execute("SELECT min(store_id) FROM stores WHERE chain_id = %s", (chain,)).fetchone()[0]
        for code, name in (("7290099977771", "מנורת חירום YGXL"), ("7290099977772", "משקה XL 330 מל")):
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
                "min_price, max_price, stores_count, seen_on) "
                "VALUES (%s, %s, %s, %s, %s, 5, 5, 1, current_date) ON CONFLICT DO NOTHING",
                (chain, code, name, [store], [500]))
        conn.commit()
    names = {r["item_name"] for r in app.find_products("XL")["results"]}
    assert "משקה XL 330 מל" in names and "מנורת חירום YGXL" not in names
    rows = app.find_products("חלב", sort_by="size_price")["results"]
    assert rows


def test_whole_word_beats_prefix(loaded):
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chain = conn.execute("SELECT chain_id FROM chains WHERE scraper = 'SHUFERSAL'").fetchone()[0]
        store = conn.execute("SELECT min(store_id) FROM stores WHERE chain_id = %s", (chain,)).fetchone()[0]
        conn.execute(
            "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
            "min_price, max_price, stores_count, seen_on) "
            "VALUES (%s, '7290099988881', 'חלבה וניל 80 גרם', %s, %s, 1, 1, 1, current_date - 5) "
            "ON CONFLICT DO NOTHING", (chain, [store], [100]))
        conn.commit()
    rows = app.find_products("חלב")["results"]
    assert rows[0]["item_name"].startswith("חלב ") and rows[0]["fit"] == 0
    halva = next(r for r in rows if r["item_name"].startswith("חלבה"))
    assert halva["fit"] == 0.5 and halva["stale"] is True


def test_size_most_chains_give_and_one_drop_per_item(loaded):
    """One chain's "30 ג" (rolls) or eggs in grams must not set the size;
    a price drop with different prices in different stores is one row."""
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        conn.execute("INSERT INTO chains (chain_id, name, scraper) VALUES ('7290000000999', "
                     "'רשת בדיקה', 'TEST3') ON CONFLICT DO NOTHING")
        conn.execute("INSERT INTO stores (chain_id, store_id, name, city) VALUES "
                     "('7290000000999', 1, 'בדיקה', 'ירושלים') ON CONFLICT DO NOTHING")
        chains = dict(conn.execute("SELECT scraper, chain_id FROM chains").fetchall())
        stores = dict(conn.execute(
            "SELECT c.scraper, min(s.store_id) FROM stores s JOIN chains c USING (chain_id) "
            "GROUP BY 1").fetchall())
        rows = [("SHUFERSAL", "נייר טואלט מולט 30 ג", None, None),
                ("RAMI_LEVY", "נייר טואלט מולט 30 גלילים", 30, "יחידות"),
                ("TEST3", "מולט נייר טואלט 30 גלילים", 30, "יחידות")]
        for scraper, name, qty, unit in rows:
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, quantity, unit_qty, "
                "store_ids, prices, min_price, max_price, stores_count, seen_on) "
                "VALUES (%s, '7290111346088', %s, %s, %s, %s, '{3990}', 39.9, 39.9, 1, "
                "current_date) ON CONFLICT DO NOTHING",
                (chains[scraper], name, qty, unit, [stores[scraper]]))
        shuf = chains["SHUFERSAL"]
        ids = [r[0] for r in conn.execute(
            "SELECT store_id FROM stores WHERE chain_id = %s ORDER BY 1", (shuf,)).fetchall()]
        conn.execute(
            "INSERT INTO price_changes VALUES (%s, '7290111346088', current_date, %s, %s, %s) "
            "ON CONFLICT DO NOTHING", (shuf, ids[:1] * 2 + ids[1:2], [990, 990, 890],
                                       [1390, 1390, 990]))
        conn.commit()
    found = [r for r in app.find_products("נייר טואלט")["results"]
             if r["item_code"] == "7290111346088"]
    assert found and all(r["size"] is None for r in found)
    drops = [r for r in app.get_price_drops() if r["item_code"] == "7290111346088"]
    # one row per chain (יש חסד shown apart), none repeated
    assert len({r["chain_name"] for r in drops}) == len(drops)


def test_zero_price_is_no_price(loaded):
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chain = conn.execute("SELECT chain_id FROM chains WHERE scraper = 'RAMI_LEVY'").fetchone()[0]
        store = conn.execute("SELECT min(store_id) FROM stores WHERE chain_id = %s", (chain,)).fetchone()[0]
        conn.execute(
            "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
            "min_price, max_price, stores_count, seen_on) "
            "VALUES (%s, '7290099966661', 'זזזבדיקה אפס', %s, '{0}', 0, 0, 1, current_date) "
            "ON CONFLICT DO NOTHING", (chain, [store]))
        conn.execute(
            "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
            "min_price, max_price, stores_count, seen_on) "
            "VALUES (%s, '7290099966662', 'זזזבדיקה אגורה', %s, '{1}', 0.01, 0.01, 1, current_date) "
            "ON CONFLICT DO NOTHING", (chain, [store]))
        got = [conn.execute("SELECT item_size(%s, %s::numeric, %s)", a).fetchone()[0] for a in (
            ("נייר טואלט טוטו 48 ג", 48, "לא ידוע"), ("נייר טואלט פסטל 40ג", 495, "מטרים"),
            ("במבה 80 ג", None, None))]
        assert got[:2] == [None, None] and float(got[2]) == 80
        conn.commit()
    assert app.find_products("זזזבדיקה")["results"] == []
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        ids = [r[0] for r in conn.execute(
            "SELECT store_id FROM stores WHERE chain_id = %s", (chain,)).fetchall()]
        # one wrong high price must not hide the right ones
        conn.execute(
            "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
            "min_price, max_price, stores_count, seen_on) "
            "VALUES (%s, '7290099966663', 'זזזיקר בדיקה', %s, %s, 15, 119.9, 2, current_date) "
            "ON CONFLICT DO NOTHING", (chain, ids[:2], [1500, 11990]))
        conn.commit()
    assert app.find_products("זזזיקר")["results"][0]["min_price"] == 15
    assert app.compare_basket(["זזזבדיקה"], chain="RAMI_LEVY")["full_baskets"] == []


def test_pack_words_and_plurals_rank_first(loaded):
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chain = conn.execute("SELECT chain_id FROM chains WHERE scraper = 'SHUFERSAL'").fetchone()[0]
        store = conn.execute("SELECT min(store_id) FROM stores WHERE chain_id = %s", (chain,)).fetchone()[0]
        for code, name in (("7290099955551", "12 ביצים טריות M"),
                           ("7290099955552", "שישיית מגבות נייר טאצ")):
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
                "min_price, max_price, stores_count, seen_on) "
                "VALUES (%s, %s, %s, %s, '{1500}', 15, 15, 1, current_date) ON CONFLICT DO NOTHING",
                (chain, code, name, [store]))
        conn.commit()
    fits = {r["item_name"]: r["fit"] for r in app.find_products("ביצים")["results"]}
    assert fits["12 ביצים טריות M"] == 0
    fits = {r["item_name"]: r["fit"] for r in app.find_products("מגבת")["results"]}
    assert fits.get("שישיית מגבות נייר טאצ") == 0.5  # a plural ranks as a prefix


def test_basket_prefers_the_plain_product(loaded):
    """"מלפפון" is the vegetable, not "מלפפונים חמוצים" (cheaper, same start);
    "כלים" does not match inside "סגולים"."""
    import psycopg

    app = loaded
    with psycopg.connect(os.environ["TEST_DATABASE_URL"]) as conn:
        chain = conn.execute("SELECT chain_id FROM chains WHERE scraper = 'RAMI_LEVY'").fetchone()[0]
        store = conn.execute("SELECT min(store_id) FROM stores WHERE chain_id = %s", (chain,)).fetchone()[0]
        for code, name, agorot in (("7290099944441", "מלפפונים חמוצים במלח", 590),
                                   ("7290099944442", "מלפפון ארוז", 990),
                                   ("7290099944443", "סבון גוף ירקות סגולים", 990)):
            conn.execute(
                "INSERT INTO products (chain_id, item_code, item_name, store_ids, prices, "
                "min_price, max_price, stores_count, seen_on) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, 1, current_date) ON CONFLICT DO NOTHING",
                (chain, code, name, [store], [agorot], agorot / 100, agorot / 100))
        conn.commit()
    basket = app.compare_basket(["מלפפון"], chain="RAMI_LEVY")
    assert basket["full_baskets"][0]["lines"][0]["item_name"] == "מלפפון ארוז"
    names = {r["item_name"] for r in app.find_products("סבון כלים")["results"]}
    assert "סבון גוף ירקות סגולים" not in names
