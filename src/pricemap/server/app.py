"""MCP server exposing Israeli supermarket prices from the database.

The server only returns data (prices, stores, history). Comparing baskets,
alerting and deciding is left to the agent that calls it.
"""

from __future__ import annotations

import contextvars
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from collections import defaultdict, deque
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg
from anyio import to_thread
from psycopg.rows import dict_row
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from pricemap.db import connect, database_url, init_schema

INSTRUCTIONS = """\
Supermarket prices in Israel, from the files that chains must publish under the
price transparency law, refreshed once a day. Prices are shelf prices in ILS
without promotions. item_code is usually the product barcode. To find
products use find_products with one short base word (e.g. "טונה") plus the
city/chain/store, and pick the relevant rows yourself; it returns every brand
and variant with prices. Search rules: chains abbreviate names and mix Hebrew
and English (e.g. "XL" for "אקסל"), so put alternatives in one call with "|"
("אקסל | XL | משקה אנרגיה"), read the `hint` in the answer, and if a product
is still missing try the brand, English spelling or a shorter word before
saying it isn't sold. When you find a product under another name, call
add_alias so the next search finds it (list_aliases shows the saved ones).
For "where is my basket cheapest" use compare_basket (one call with all the
lines); never add up prices of stores that are missing items yourself.
Then get_prices (every store), compare_chains (per chain) or
get_price_history. get_promotions lists today's promotions (sort_by="discount"
for the biggest real discounts); get_price_drops lists recent shelf price cuts.
יש חסד and יש בשכונה are shown as chains of their own (their stores are in
Shufersal's files); chain="שופרסל" leaves them out.
data_status shows which chains are loaded (their exact names) and how fresh
their prices are; every price also carries its price_date. Store ids are per chain. Product and store names are in Hebrew, so
search in Hebrew."""

# Who sees which tools: guests (no key) see the public ones; a personal key
# adds the watchlist; the owner's key (MCP_API_KEY) also sees the admin tools.
OWNER_TOOLS = {"create_api_key", "list_api_keys", "update_api_key", "remove_alias"}
KEY_TOOLS = {"add_to_watchlist", "remove_from_watchlist", "get_watchlist"}


class _Server(MCPServer):
    async def list_tools(self):
        user = current_user.get()
        hidden = set()
        if user != ADMIN:
            hidden |= OWNER_TOOLS
        if user == GUEST:
            hidden |= KEY_TOOLS
        return [t for t in await super().list_tools() if t.name not in hidden]


mcp = _Server(name="super-price-map", instructions=INSTRUCTIONS, version="0.1.0")

# ChatGPT and others ask before every call of a tool not marked read-only.
READ = ToolAnnotations(readOnlyHint=True, openWorldHint=False)
WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=False, openWorldHint=False)
DELETE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False)

MAX_LIMIT = 500
ADMIN = "admin"
DEFAULT_DAILY_LIMIT = 200
PER_MINUTE_LIMIT = int(os.environ.get("PER_MINUTE_LIMIT", "30"))
# Anyone may connect without a key (as a limited guest); set to 0 to require keys.
PUBLIC_ACCESS = os.environ.get("PUBLIC_ACCESS", "1") not in ("0", "false", "no")
GUEST = "guest"

# Who is calling: "admin" for MCP_API_KEY, otherwise the name of their key.
current_user: contextvars.ContextVar[str] = contextvars.ContextVar("current_user", default=ADMIN)


# --------------------------------------------------------------------------- helpers


def _clean(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def query(sql: str, params: dict | None = None, write: bool = False) -> list[dict]:
    params = dict(params or {})
    if "chain" in params:
        sub_names, sub_ids = _sub_chains_named(params["chain"])
        params |= {"chain_scrapers": _chains_named(params["chain"]),
                   "sub_chains": sub_names or None, "sub_chain_ids": sub_ids}
    params.setdefault("sub_chains", None)
    params.setdefault("split_subs", list(SPLIT_SUB_CHAINS))
    # "שופרסל" means Shufersal without the sub-chains shown as chains of their own.
    params.setdefault("exclude_split", bool(params.get("chain")) and not params["sub_chains"])
    with psycopg.connect(database_url(), row_factory=dict_row, connect_timeout=15) as conn:
        with conn.cursor() as cur:
            # Fail fast instead of hanging when the data is locked by an ingest.
            cur.execute("SET statement_timeout = '45s'; SET lock_timeout = '15s'")
            try:
                cur.execute(sql, params)
            except (psycopg.errors.QueryCanceled, psycopg.errors.LockNotAvailable) as exc:
                raise ToolError("The database is busy (the nightly price update). "
                                "Try again in a minute.") from exc
            rows = cur.fetchall() if cur.description else []
        if write:
            conn.commit()
    return [{k: _clean(v) for k, v in row.items()} for row in rows]


def _limit(limit: int) -> int:
    return max(1, min(int(limit), MAX_LIMIT))


# Common names people use for a chain ("משנת יוסף" for "קי טי יבוא ושווק").
CHAIN_ALIASES = {
    "SHUFERSAL": "שופרסל דיל אקספרס",
    "RAMI_LEVY": "רמי לוי",
    "YOHANANOF": "יוחננוף",
    "OSHER_AD": "אושר עד",
    "VICTORY_NEW_SOURCE": "ויקטורי",
    "VICTORY": "ויקטורי",
    "HAZI_HINAM": "חצי חינם",
    "NETIV_HASED": "נתיב החסד סופר חסד שירה מרקט",
    "TIV_TAAM": "טיב טעם",
    "SUPER_SAPIR": "ראי מרקט סופר ספיר נטו",
    "YAYNO_BITAN_AND_CARREFOUR": "קרפור יינות ביתן",
    "CITY_MARKET_SHOPS": "סיטי מרקט",
    "CITY_MARKET_KIRYATGAT": "סיטי מרקט קרית גת",
    "KING_STORE": "קינג סטור",
    "ZOL_VEBEGADOL": "זול ובגדול",
    "GOOD_PHARM": "גוד פארם",
    "WOLT": "וולט מרקט",
    "DOR_ALON": "דור אלון אלונית",
    "SALACH_DABACH": "סאלח דבאח",
    "FRESH_MARKET_AND_SUPER_DOSH": "פרש מרקט סופר דוש",
    "BAREKET": "סופר ברקת",
    "MAAYAN_2000": "מעיין אלפיים 2000",
    "SHUK_AHIR": "שוק העיר",
    "SHEFA_BARCART_ASHEM": "שפע ברכת השם",
    "KESHET": "קשת טעמים",
    "POLIZER": "פוליצר",
    "SUPER_YUDA": "סופר יודה",
    "MAHSANI_ASHUK_NEW_SOURCE": "מחסני השוק",
    "HET_COHEN_NEW_SOURCE": "ח. כהן ח כהן",
    "SUPER_PHARM": "סופר פארם",
    "YELLOW": "יילו פז",
    "STOP_MARKET": "סטופ מרקט",
    "MESHMAT_YOSEF_1": "משנת יוסף קיי טי קיטי",
    "MESHMAT_YOSEF_2": "משנת יוסף קיי טי קיטי",
}


# Latin names, for people who type the chain in English.
CHAIN_LATIN = {
    "SHUFERSAL": "shufersal deal express", "RAMI_LEVY": "rami levy",
    "YOHANANOF": "yohananof yochananof", "OSHER_AD": "osher ad", "VICTORY": "victory",
    "VICTORY_NEW_SOURCE": "victory", "HAZI_HINAM": "hazi hinam chatzi chinam",
    "NETIV_HASED": "netiv hahesed netiv hesed", "TIV_TAAM": "tiv taam",
    "SUPER_SAPIR": "rai market super sapir", "YAYNO_BITAN_AND_CARREFOUR": "carrefour yeinot bitan",
    "CITY_MARKET_SHOPS": "city market", "CITY_MARKET_KIRYATGAT": "city market kiryat gat",
    "KING_STORE": "king store", "ZOL_VEBEGADOL": "zol vebegadol", "GOOD_PHARM": "good pharm",
    "WOLT": "wolt market", "DOR_ALON": "dor alon alonit", "SALACH_DABACH": "salach dabach",
    "FRESH_MARKET_AND_SUPER_DOSH": "fresh market super dosh", "BAREKET": "bareket",
    "MAAYAN_2000": "maayan 2000 mayan", "SHUK_AHIR": "shuk hair", "KESHET": "keshet teamim",
    "SHEFA_BARCART_ASHEM": "shefa birkat hashem", "POLIZER": "polizer", "SUPER_YUDA": "super yuda",
    "MAHSANI_ASHUK_NEW_SOURCE": "mahsanei hashuk", "HET_COHEN_NEW_SOURCE": "het cohen",
    "SUPER_PHARM": "super pharm superpharm", "YELLOW": "yellow paz", "STOP_MARKET": "stop market",
    "MESHMAT_YOSEF_1": "mishnat yosef kt", "MESHMAT_YOSEF_2": "mishnat yosef kt",
}
_FINALS = str.maketrans("ךםןףץ", "כמנפצ")
# Words that only say "a chain/a company"; a query need not match them.
_GENERIC = {"רשת", "רשתות", "סופר", "סופרמרקט", "מרקט", "שיווק", "בעמ", "חברת", "יבוא", "ושיווק",
            "סניף", "סניפי", "super", "market", "supermarket", "the", "ltd"}


def _norm_words(text: str) -> list[str]:
    """Words of a chain name, spelled one way: no punctuation (ג.מ. -> גמ,
    בע"מ -> בעמ), no final letters, and double yod/vav as one (מעיין = מעין)."""
    text = re.sub(r"[\"'`׳״.\-_/,()]", lambda m: "" if m.group() in "\"'`׳״." else " ",
                  text.lower()).translate(_FINALS)
    text = re.sub(r"יי+", "י", re.sub(r"וו+", "ו", text))
    return [w for w in text.split() if w]


def _one_edit(a: str, b: str) -> bool:
    """a and b differ by at most one letter (changed, added or missing)."""
    if abs(len(a) - len(b)) > 1:
        return False
    if len(a) == len(b):
        return sum(x != y for x, y in zip(a, b)) <= 1
    if len(a) > len(b):
        a, b = b, a
    return any(b[:i] + b[i + 1:] == a for i in range(len(b)))


def _word_fits(word: str, names: list[str]) -> bool:
    for n in names:
        if n == word or (len(word) >= 2 and n.startswith(word)):
            return True
        # One typo in a longer word (מעיים / מעין, carefour / carrefour).
        # The first letter must agree, or קיטי would find סיטי מרקט.
        if len(word) >= 4 and word[0] == n[:1] and _one_edit(word, n):
            return True
    return False


_chain_names_cache: tuple[float | None, dict[str, str]] = (None, {})


def _chain_names() -> dict[str, str]:
    """Every name of every chain, by scraper: common, Latin and official."""
    global _chain_names_cache
    stamp, names = _chain_names_cache
    if stamp is None or time.monotonic() - stamp > 3600:
        names = {k: v for k, v in CHAIN_ALIASES.items()}
        for k, v in CHAIN_LATIN.items():
            names[k] = names.get(k, "") + " " + v
        try:
            with psycopg.connect(database_url(), connect_timeout=10) as conn:
                for scraper, name in conn.execute(
                        "SELECT scraper, string_agg(coalesce(name, ''), ' ') FROM chains "
                        "WHERE scraper IS NOT NULL GROUP BY scraper"):
                    names[scraper] = names.get(scraper, "") + " " + (name or "")
        except Exception as exc:  # noqa: BLE001 - the built-in names still work
            print(f"chain names: {exc}")
        _chain_names_cache = (time.monotonic(), names)
    return names


def _chains_named(text: str | None) -> list[str]:
    """Scrapers whose names fit the text, however it is spelled: every word of
    the text (except words like "רשת" or "סופר") must start a word of one of
    the chain's names, allowing one typo, so "מעיין 2000", "מעין אלפיים",
    "maayan" and "ג.מ. מעיין" all find Maayan 2000."""
    words = _norm_words(text or "")
    if not words:
        return []
    needed = [w for w in words if w not in _GENERIC] or words
    found = []
    for scraper, names in _chain_names().items():
        name_words = _norm_words(names)
        if all(_word_fits(w, name_words) for w in needed) or \
                (len(words) > 1 and _word_fits("".join(words), name_words)):  # שופר-סל
            found.append(scraper)
    return found

_sub_chains_cache: tuple[float | None, list[tuple[str, str]]] = (None, [])


def _split_chain_ids() -> list[str]:
    """Chains that have stores in SPLIT_SUB_CHAINS."""
    _sub_chains_named("x")  # fills the cache
    return sorted({cid for cid, sub in _sub_chains_cache[1] if sub in SPLIT_SUB_CHAINS})


def _sub_chains_named(text: str | None) -> tuple[list[str], list[str]]:
    """Sub-chains (stores.sub_chain, e.g. Shufersal's "יש חסד", "יש בשכונה",
    Netiv Hesed's "בר-כל") whose whole name is the text, spelled any way;
    returns their names and chain ids. "שופרסל" alone names no sub-chain."""
    global _sub_chains_cache
    words = _norm_words(text or "")
    if not words:
        return [], []
    stamp, subs = _sub_chains_cache
    if stamp is None or time.monotonic() - stamp > 3600:
        try:
            with psycopg.connect(database_url(), connect_timeout=10) as conn:
                subs = conn.execute("SELECT DISTINCT chain_id, sub_chain FROM stores "
                                    "WHERE sub_chain ~ '[^0-9 ]'").fetchall()
        except Exception as exc:  # noqa: BLE001
            print(f"sub-chains: {exc}")
        _sub_chains_cache = (time.monotonic(), subs)
    names, ids = set(), set()
    for chain_id, sub in subs:
        sub_words = _norm_words(sub)
        same = len(sub_words) == len(words) and all(
            _word_fits(w, [n]) and _word_fits(n, [w]) or w == n for w, n in zip(words, sub_words))
        if same or "".join(words) == "".join(sub_words):
            names.add(sub)
            ids.add(chain_id)
    return sorted(names), sorted(ids)


CHAIN_FILTER = """(%(chain)s::text IS NULL OR c.chain_id = %(chain)s OR c.scraper ILIKE %(chain)s
                   OR c.name ILIKE '%%' || %(chain)s || '%%'
                   OR c.scraper = ANY(%(chain_scrapers)s::text[])
                   OR c.chain_id = ANY(%(sub_chain_ids)s::text[]))"""
# Also narrows to a sub-chain when the chain filter names one ("יש חסד").
CITY_FILTER = """(%(city)s::text IS NULL OR s.city ILIKE '%%' || %(city)s || '%%')
                 AND (%(sub_chains)s::text[] IS NULL OR s.sub_chain = ANY(%(sub_chains)s))
                 AND (NOT %(exclude_split)s OR s.sub_chain IS NULL
                      OR s.sub_chain <> ALL(%(split_subs)s))"""
# Sub-chains shown as chains of their own (RUVI, 2027-01-01): their stores
# are in Shufersal's files, but people see them as separate chains.
SPLIT_SUB_CHAINS = ("יש חסד", "יש בשכונה")
# The chain name of a store row: the sub-chain for those, else the chain.
CHAIN_NAME = "(CASE WHEN s.sub_chain = ANY(%(split_subs)s) THEN s.sub_chain ELSE c.name END)"
STORE_FILTER = "(%(store_ids)s::int[] IS NULL OR x.store_id = ANY(%(store_ids)s))"

# A tenth of the product's median store price (0 when no price is that low):
# a store price under it is a placeholder. The median, not the highest, so
# one wrong high price cannot hide the right ones.
PRICE_MED = ("(CASE WHEN p.min_price * 10 >= p.max_price THEN 0 ELSE "
             "(SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY v) FROM unnest(p.prices) v WHERE v > 10) END)")
# Every store price of the matching products, one row per product and store.
STORE_PRICES = """
    FROM products p
    JOIN chains c USING (chain_id)
    CROSS JOIN LATERAL (SELECT * FROM unnest(p.store_ids, p.prices) AS u(store_id, agorot)
                        WHERE u.agorot > 10 AND u.agorot * 10 >= """ + PRICE_MED + """) x
    -- 0.10 or less, or under a tenth of the product's median price: a placeholder
    LEFT JOIN stores s ON s.chain_id = p.chain_id AND s.store_id = x.store_id
"""
# The lowest real price (10 agorot or more) of a packed row.
MIN_PRICE = ("(CASE WHEN p.min_price > 0.1 AND p.min_price * 10 >= p.max_price THEN p.min_price ELSE "
             "(SELECT min(v) FROM unnest(p.prices) v WHERE v > 10 AND v * 10 >= " + PRICE_MED
             + ") / 100.0 END)")


def _codes(item_codes: list[str]) -> list[str]:
    return [c.strip().lstrip("0") or c.strip() for c in item_codes if c and c.strip()]


# --------------------------------------------------------------------------- tools


@mcp.tool(annotations=READ)
def data_status() -> dict:
    """The chains in the database (exact names, ids, stores, products and the
    date of their prices), when each was last refreshed, and how much is
    stored."""
    runs = query(
        """SELECT DISTINCT ON (chain) chain, status, started_at, finished_at,
                  stores_count AS store_files, prices_count AS store_prices,
                  changes_count AS changed_prices, error
           FROM ingest_runs ORDER BY chain, started_at DESC"""
    )
    totals = query(
        """SELECT (SELECT count(*) FROM chains) AS chains,
                  (SELECT count(*) FROM stores) AS stores,
                  (SELECT count(*) FROM products) AS chain_products,
                  (SELECT count(DISTINCT item_code) FROM products) AS distinct_items,
                  (SELECT coalesce(sum(stores_count), 0) FROM products) AS store_prices,
                  (SELECT max(seen_on) FROM products) AS latest_price_date,
                  pg_size_pretty(pg_database_size(current_database())) AS database_size"""
    )[0]
    # Stores that have prices but no city are invisible to city searches.
    coverage = query(
        """WITH priced AS (
               SELECT DISTINCT p.chain_id, sid FROM products p, unnest(p.store_ids) sid)
           SELECT c.scraper AS chain, count(*) AS stores_with_prices,
                  count(s.city) FILTER (WHERE s.city NOT IN ('unknown', 'לא רשום'))
                      AS stores_with_city
           FROM priced pr JOIN chains c USING (chain_id)
           LEFT JOIN stores s ON s.chain_id = pr.chain_id AND s.store_id = pr.sid
           GROUP BY c.scraper ORDER BY c.scraper"""
    )
    missing = [r for r in coverage if r["stores_with_city"] < r["stores_with_prices"]]
    # Chains whose prices are older than 2 days: say so instead of passing
    # old prices off as today's.
    stale = query(
        """SELECT c.scraper AS chain, c.name, max(p.seen_on) AS prices_date
           FROM products p JOIN chains c USING (chain_id)
           GROUP BY c.scraper, c.name
           HAVING max(p.seen_on) < current_date - 2 ORDER BY 3"""
    )
    chains = list_chains()
    return {"totals": totals, "chains": chains, "last_runs": runs,
            "stale_chains": stale,
            "stores_without_city": missing,
            "note": "Stores listed in stores_without_city have prices but no known city, "
                    "so city searches skip them; search by chain instead. Chains in "
                    "stale_chains were not updated lately: tell the user the date of "
                    "their prices."}


# Not a tool any more (find_products / data_status cover it); kept for tests.
def list_chains() -> list[dict]:
    """Chains in the database, with their number of stores and products.
    Sub-chains shown apart (יש חסד, יש בשכונה) get rows of their own."""
    return query(
        f"""WITH g AS (
                SELECT c.chain_id, {CHAIN_NAME} AS name, c.scraper,
                       array_agg(s.store_id) AS ids
                FROM chains c LEFT JOIN stores s USING (chain_id)
                GROUP BY c.chain_id, {CHAIN_NAME}, c.scraper)
            SELECT g.chain_id, g.name, g.scraper, cardinality(array_remove(g.ids, NULL)) AS stores,
                   (SELECT count(*) FROM products p
                    WHERE p.chain_id = g.chain_id AND p.store_ids && g.ids) AS products,
                   (SELECT max(seen_on) FROM products p WHERE p.chain_id = g.chain_id) AS prices_date
            FROM g ORDER BY g.name""",
        {},
    )


@mcp.tool(annotations=READ)
def find_stores(
    city: str | None = None,
    chain: str | None = None,
    name: str | None = None,
    limit: int = 50,
) -> list[dict]:
    """Find stores by city, chain (id, name or scraper name such as SHUFERSAL)
    or store name."""
    return query(
        f"""SELECT c.chain_id, {CHAIN_NAME} AS chain_name, s.store_id, s.name, s.sub_chain,
                   s.address, s.city
            FROM stores s JOIN chains c USING (chain_id)
            WHERE {CHAIN_FILTER} AND {CITY_FILTER}
              AND (%(name)s::text IS NULL OR s.name ILIKE '%%' || %(name)s || '%%')
            ORDER BY c.name, s.city, s.store_id LIMIT %(limit)s""",
        {"chain": chain, "city": city, "name": name, "limit": _limit(limit)},
    )


# Not a tool any more (find_products / data_status cover it); kept for tests.
def search_products(query_text: str, chain: str | None = None, limit: int = 20) -> list[dict]:
    """Search products by name (all words must match; names are in Hebrew) or
    by barcode. One row per item code, with its price range across all stores
    of all chains (or of one chain)."""
    words = [w for w in query_text.split() if w]
    is_code = query_text.strip().isdigit()
    return query(
        f"""SELECT p.item_code,
                   mode() WITHIN GROUP (ORDER BY p.item_name) AS item_name,
                   mode() WITHIN GROUP (ORDER BY p.manufacturer) AS manufacturer,
                   max(p.quantity) AS quantity, max(p.unit_qty) AS unit_qty,
                   min(p.min_price) AS min_price, max(p.max_price) AS max_price,
                   count(*) AS chains, sum(p.stores_count) AS stores
            FROM products p JOIN chains c USING (chain_id)
            WHERE {CHAIN_FILTER}
              AND (CASE WHEN %(is_code)s THEN p.item_code = ltrim(%(code)s, '0')
                        ELSE (SELECT bool_and(p.item_name ILIKE '%%' || w || '%%')
                              FROM unnest(%(words)s::text[]) AS w) END)
            GROUP BY p.item_code
            ORDER BY sum(p.stores_count) DESC, min(p.min_price)
            LIMIT %(limit)s""",
        {"chain": chain, "is_code": is_code, "code": query_text.strip(), "words": words,
         "limit": _limit(limit)},
    )


HEBREW_PREFIXES = "הובלמשכ"
FUZZY_HINT = ("add_alias(word, alias) saves another name of a word for everyone, so the "
              "next search finds it directly.")


def _search_terms(query_text: str) -> list[str]:
    """Words to look for. A leading Hebrew prefix letter (ה ו ב ל מ ש כ) is
    dropped from words of 4+ letters, so "בשמן" also finds "שמן" and "הטונה"
    finds "טונה". Matching is by substring, so "טונה" also finds "פילטונה"."""
    terms = []
    for word in query_text.replace('"', " ").replace("'", " ").split():
        if len(word) >= 4 and word[0] in HEBREW_PREFIXES:
            word = word[1:]
        terms.append(word)
    return terms


def _aliases(words: list[str]) -> dict[str, list[str]]:
    """Saved other names of each word (see add_alias)."""
    keys = sorted({w.lower() for w in words} | {w[1:].lower() for w in words
                                                 if len(w) >= 4 and w[0] in HEBREW_PREFIXES})
    if not keys:
        return {}
    found: dict[str, list[str]] = {}
    for row in query("SELECT term, alias FROM search_aliases WHERE term = ANY(%(k)s) "
                     "ORDER BY term, alias", {"k": keys}):
        found.setdefault(row["term"], []).append(row["alias"])
    return found


def _excludes(query_text: str) -> tuple[str, list[str]]:
    """Split off words starting with "-" ("שמן -שמנת"): names containing them
    are left out."""
    keep, drop = [], []
    for word in query_text.split():
        (drop if word.startswith("-") and len(word) > 1 else keep).append(word)
    return " ".join(keep), [w[1:] for w in drop]


def _next_word(item: str, item_name: str) -> str:
    """The word after the line's last word in a product name, skipping words
    like ארוז or טרי: "ערבית" for "חסה" in "חסה ערבית ארוזה"."""
    words = item.split()
    name = re.sub(r"[^א-ת ]", " ", item_name or "").split()
    k = next((j for j, w in enumerate(name) if words and w.startswith(words[-1][:3])), None)
    return next((w for w in (name[k + 1:] if k is not None else [])
                 if not re.fullmatch(_PLAIN, w) and not re.fullmatch(_UNIT_WORDS, w)), "")


def _number_forms(w: str) -> list[str]:
    """Hebrew singular/plural forms of a word: "מגבת" -> "מגבות",
    "עגבניות" -> "עגבניה", "מלפפון" -> "מלפפונים". Forms under 4 letters are
    left out ("ביצים" -> "ביצה" but not "ביצ")."""
    if not re.fullmatch(r"[א-ת]{3,}", w):
        return []
    to_final = str.maketrans("כמנפצ", "ךםןףץ")
    from_final = str.maketrans("ךםןףץ", "כמנפצ")
    if w.endswith("ות"):
        forms = [w[:-2] + "ה", w[:-2] + "ת"]
    elif w.endswith("ים"):
        forms = [w[:-3] + w[-3].translate(to_final), w[:-2] + "ה"]
    elif w[-1] in "הת":
        forms = [w[:-1] + "ות"]
    elif w[-1] in "יו":
        forms = []
    else:
        forms = [w[:-1] + w[-1].translate(from_final) + "ים"]
    return [f for f in forms if len(f) >= 4 and f != w]


def _construct_form(w: str) -> list[str]:
    """The form of a plural before another word: "חיתולים" -> "חיתולי"
    ("חיתולי בייביסיטר"), "מגבונים" -> "מגבוני". The same product."""
    if re.fullmatch(r"[א-ת]{3,}ים", w):
        return [w[:-1]]
    return []


def _construct_singular(w: str) -> list[str]:
    """A plural before another word names the single item too: "תפוחי אדמה"
    is also sold as "תפוח אדמה". Only for the form ending in י (4+ letters
    before it) that another word follows."""
    if re.fullmatch(r"[א-ת]{4,}י", w):
        return [w[:-1]]
    return []


NO_WORDS = ("ללא", "בלי", "נטול", "נטולת", "נטולי")


def _expand(query_text: str) -> list[list[list[str]]]:
    """Search groups. "|" separates alternatives (a row may match any group);
    in a group every word must match, and a word matches itself, itself
    without a Hebrew prefix letter, or any of their saved aliases.
    Returns groups -> words -> alternatives (the word as typed first)."""
    parts = [part.replace('"', " ").replace("'", " ").split() for part in query_text.split("|")]
    stripped = {w: _search_terms(w)[0] for part in parts for w in part}
    phrases = [" ".join(part).lower() for part in parts if 2 <= len(part) <= 3]
    aliases = _aliases(list(stripped) + list(stripped.values()) + phrases)
    # a saved other name of the whole phrase ("נייר אלומיניום" = "רדיד
    # אלומיניום") is one more alternative
    more = []
    for part in list(parts):
        for a in aliases.get(" ".join(part).lower(), []) if 2 <= len(part) <= 3 else []:
            alt = a.replace('"', " ").replace("'", " ").split()
            if alt and alt not in parts:
                parts.append(alt)
                for w in alt:
                    if w not in stripped:
                        stripped[w] = _search_terms(w)[0]
                        more.append(w)
    if more:
        aliases.update(_aliases(more + [stripped[w] for w in more]))
    out = []
    for part in parts:
        words = []
        for wn, w in enumerate(part):
            alts = [w] + ([stripped[w]] if stripped[w] != w else [])
            # "ללא" = "נטול" = "בלי" only before another word ("ללא לקטוז"):
            # "קפה נטול" means decaf, not "קפה ... בלי הל"
            keys = ({w.lower(), stripped[w].lower()}
                    if not (w in NO_WORDS and wn == len(part) - 1) else set())
            for key in keys:
                alts += [a for a in aliases.get(key, []) if a.lower() not in map(str.lower, alts)]
            alts += [f for f in _number_forms(w) + _construct_form(w) if f not in alts]
            if wn < len(part) - 1 and (len(part) < 2 or not part[wn + 1].isdigit()):
                alts += [f for f in _construct_singular(w) if f not in alts]
            words.append(alts)
        if words and words not in out:
            out.append(words)
    return out


# Codes that chains give their own products (fresh produce: 7290000000169 is
# potatoes in one chain and watermelon in another), not real barcodes: their
# names, sizes and counts in other chains say nothing about this product.
SHOP_CODES = "'^729(0000000|0000999)'"
# Other chains' names are borrowed only when two or more chains' names have
# the line's words: one chain reusing a code for its own product ("פלפל
# שיפקה" on an avocado's code) must not bring it in.
BORROW_OK = "count(DISTINCT a.chain_id) >= 2"


# A number after these words is the product's size or stage ("חיתולים מידה 5"):
# it must follow the word, not be any number in the name ("מידה 1, 2-5 ק"ג").
SIZE_NUMBER_WORDS = ("מידה", "שלב", "מס", "מספר")
# diapers are sized "מידה 4" in some chains and "שלב 4" in others
SIZE_WORD_SAME = {"מידה": "מידה|שלב", "שלב": "מידה|שלב"}


def _size_number(group: list[list[str]], wi: int) -> str | None:
    """A regex for word wi when it is a number right after a size word."""
    alt = group[wi][0]
    if wi > 0 and alt.isdigit() and len(alt) <= 2 and group[wi - 1][0] in SIZE_NUMBER_WORDS:
        word = SIZE_WORD_SAME.get(group[wi - 1][0], group[wi - 1][0])
        return rf"({word})[^0-9א-ת+]{{0,3}}{alt}(?![0-9]|\s*\+)"
    return None


def _like(text: str) -> str:
    return "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def _match_sql(groups: list[list[list[str]]], columns: list[str], params: dict,
               name: str = "m", fuzzy: bool = False, code_col: str | None = None,
               excludes: list[str] | None = None) -> str:
    """SQL condition for the search groups, with its values added to params.
    Built as plain ORs/ANDs of ILIKE so Postgres can use the trigram index.
    fuzzy=True matches similar spellings instead (pg_trgm word similarity) on
    the first column, using only the words as typed."""
    ors = []
    for gi, group in enumerate(groups):
        ands = []
        for wi, alts in enumerate(group):
            parts = []
            sized = None if fuzzy else _size_number(group, wi)
            if (not fuzzy and wi + 1 < len(group) and alts[0] in SIZE_WORD_SAME
                    and _size_number(group, wi + 1)):
                # "מידה" before its number: the number's regex checks the word
                continue
            if sized:
                key = f"{name}_{gi}_{wi}_s"
                params[key] = sized
                ands.append("(" + " OR ".join(f"{col} ~* %({key})s" for col in columns) + ")")
                continue
            for ai, alt in enumerate(alts[:1] if fuzzy else alts):
                key = f"{name}_{gi}_{wi}_{ai}"
                if code_col and alt.isdigit() and len(alt) >= 7:
                    params[key] = alt.lstrip("0")
                    parts.append(f"{code_col} = %({key})s")
                elif fuzzy:
                    params[key] = alt
                    parts.append(f"%({key})s <%% {columns[0]}")
                elif ai > 0 and alts[0].endswith(alt) and len(alts[0]) == len(alt) + 1:
                    # The word without a Hebrew prefix letter ("כלים" -> "לים")
                    # only at the start of a word, not inside one ("סגולים").
                    params[key] = "(^|[^א-ת])" + re.escape(alt)
                    parts += [f"{col} ~* %({key})s" for col in columns]
                elif re.fullmatch(r"[A-Za-z]{1,3}", alt):
                    # Short Latin words (XL, TEN) as whole words only, not
                    # inside model codes like "YGXL".
                    params[key] = rf"(^|[^A-Za-z]){alt}([^A-Za-z]|$)"
                    parts += [f"{col} ~* %({key})s" for col in columns]
                else:
                    params[key] = _like(alt)
                    parts += [f"{col} ILIKE %({key})s" for col in columns]
            ands.append("(" + " OR ".join(parts) + ")")
        ors.append("(" + " AND ".join(ands) + ")")
    cond = "(" + " OR ".join(ors) + ")" if ors else "false"
    for ei, word in enumerate(excludes or []):
        key = f"{name}_x{ei}"
        params[key] = _like(word)
        cond += f" AND NOT ({columns[0]} ILIKE %({key})s)"
    return cond


# The name in Hebrew letters only, without one-letter words and words that
# do not change what fresh produce is ("עגבניה ארוזה טריה ק\"ג" -> "עגבניה").
_PLAIN = r"(ארוז|ארוזה|ארוזים|ארוזות|ברשת|רשת|בשקית|בתפזורת|במשקל|טרי|טריה|טריים|טריות|מובחר|מובחרת|מובחרים|מובחרות|לקג|קג|יח|סוג|[א-ת])"
# Units and counts after a product's name: not a kind of it ("ביצים 12 יחידות").
_UNIT_WORDS = (r"(יחידות|יחידה|יחי|גרם|גרמים|גר|ליטר|ליטרים|מל|מיליליטר|קילו|קילוגרם|"
               r"גלילים|גליל|שכבות|שכבתי|דפים|מארז|שישיית|זוג)")
# How many units a pack holds (12 eggs, a 4-pack of tuna), for lines with no
# weight or volume: 12 eggs are not 18 eggs.
COUNT_SQL = r"""(CASE WHEN p.item_name ~ 'תריסר' THEN 12
    WHEN p.item_name ~ '(רביעי)' THEN 4 WHEN p.item_name ~ '(שלישי)' THEN 3
    WHEN p.item_name ~ '(שישי|שישיית)' THEN 6
    ELSE coalesce(
        (regexp_match(p.item_name, '(\d{1,3})\s*(יח|יחידות|ביצים|גליל|שקיות|ממחטות)'))[1]::int,
        (regexp_match(p.item_name, '(?:^|\D)(\d{1,2})\s*[*xX]\s*\d'))[1]::int,
        (regexp_match(p.item_name, '^(\d{1,3})\s+[א-ת]'))[1]::int,
        -- "6מגבות נייר": a count touching the word, but not a unit ("1ליטר")
        (regexp_match(p.item_name, '^(\d{1,2})(?!(ג|גר|גרם|מל|ל|ליטר|ק|קג|מ"ל|ק"ג)([^א-ת]|$))[א-ת]'))[1]::int,
        CASE WHEN p.unit_qty ~ '^יח' AND p.quantity BETWEEN 2 AND 100 THEN p.quantity::int END)
    END)"""
# Whether a product is sold by volume (true), by weight (false) or neither.
VOLUME_SQL = r"""(CASE
    WHEN p.item_name ~ '\d\s*(מיליליטר|ליטר|מ"ל|מ''ל|מל|ל'')(?![א-ת])'
         OR p.unit_qty ~* '(ליטר|מיליליטר|^\s*מ\W{0,2}ל\W{0,2}\s*$|סמ"ק|^ml$)'
         THEN true
    WHEN p.item_name ~ '\d\s*(גרם|גר|ג''|ג|ק"ג|ק''ג|קג|קילו)(?![א-ת])'
         OR p.unit_qty ~* '(גרם|גרמ|^\s*ג\W?ר?\W?\s*$|ק\W?ג|קילו|^kg$|^g$)'
         THEN false END)"""


PLAIN_NAME = ("trim(regexp_replace(regexp_replace("
              "regexp_replace(p.item_name, '[^א-ת]+', ' ', 'g'), "
              "'(^| )" + _PLAIN + "(?= |$)', '', 'g'), '\\s+', ' ', 'g'))")
PACK_WORDS = ("מארז", "מארזי", "ארוז", "ארוזות", "שישיית", "שישייה", "רביעיית", "רביעייה",
              "שלישיית", "זוג", "חבילת", "חבילה", "תריסר", "גליל", "קרטון", "מבצע")


def _rank_sql(groups: list[list[list[str]]], column: str, params: dict, name: str = "r",
              lift: bool = False) -> str:
    """How well a name fits, 0 best. Product names start with what the
    product is ("שמן קנולה 1 ליטר", but "סרדינים בשמן סויה"), so:
    0 = the name starts with the word as a whole word ("חלב 3%"),
    0.5 = the first word only starts with it ("חלבה" for "חלב"),
    1 = a later word of the name starts with it, 2 = it is only inside a word."""
    cases = []
    # Leading numbers and pack words do not name the product ("12 ביצים",
    # "שישיית מגבות נייר", "מארז 4 טונה"): rank the name without them.
    raw_column = column
    column = (f"regexp_replace({column}, '^((\\d\\S*|{'|'.join(PACK_WORDS)})\\s+)+', '')")
    for gi, group in enumerate(groups):
        # Singular/plural forms ("מגבות" for "מגבת") rank as prefix matches.
        plurals = _number_forms(group[0][0]) if group[0] else []
        construct = _construct_form(group[0][0]) if group[0] else []
        alts = list(group[0]) + [f for f in plurals + construct if f not in group[0]]
        # The line's other words must start a word of the name: "שמן זית" is
        # not "שמן קנולה עץ הזית" (זית only inside "הזית"); such names rank 1.
        others = []
        for wi, word in enumerate(group[1:]):
            forms = list(word) + [f for f in _number_forms(word[0]) if f not in word]
            key = f"{name}_{gi}_o{wi}"
            params[key] = "(^|[^א-תA-Za-z])(" + "|".join(re.escape(f) for f in forms) + ")"
            # on the whole name: "12 ביצים טריות M" has the line's "12" first
            others.append(f"{raw_column} ~* %({key})s")
        lift_g = f"CASE WHEN {' AND '.join(others)} THEN 0 ELSE 1 END" if others and lift else None
        for ai, alt in enumerate(alts):
            key = f"{name}_{gi}_{ai}"
            params[key] = alt.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            params[key + "w"] = "^" + re.escape(alt) + "([^א-תA-Za-z]|$)"
            # A plural ranks as a prefix match: "מלפפונים חמוצים" is not
            # "מלפפון", but "שישיית מגבות נייר" is still close to "מגבת נייר".
            # The form before another word ("חיתולי בייביסיטר") is the same
            # word: it ranks 0 when another word follows.
            top = "0.5" if alt in plurals else "0"
            if alt in construct:
                # ...unless the full word comes later: then "ביצי" is a brand
                # ("ביצי הכפר ביצים אורגניות"), and the later word ranks it
                params[key + "w"] = ("^" + re.escape(alt) + "\\s+(?!.*\\s" + re.escape(group[0][0])
                                     + "([^א-תA-Za-z]|$))[א-תA-Za-z]")
            case = (f"CASE WHEN {column} ~* %({key}w)s THEN {top} "
                    f"WHEN {column} ILIKE %({key})s || '%%' THEN 0.5 "
                    f"WHEN {column} ILIKE '%% ' || %({key})s || '%%' THEN 1 ELSE 2 END")
            cases.append(f"GREATEST({case}, {lift_g})" if lift_g else case)
    if not cases:
        return "2"
    # the cleaned name once per row, not once per alternative
    return f"(SELECT LEAST({', '.join(cases).replace(column, 'rn.n')}) FROM (SELECT {column} AS n) rn)"


def _lift_sql(groups: list[list[list[str]]], column: str, params: dict, name: str) -> str:
    """1 when the line's other words do not all start a word of this name
    (0 otherwise, the best over the "|" alternatives). Judged on the store's
    own name: other chains often leave out "12" or "M", so the barcode's
    consensus over chains judges only what the product is."""
    cases = []
    for gi, group in enumerate(groups):
        others = []
        for wi, word in enumerate(group[1:]):
            if word[0] in SIZE_WORD_SAME and _size_number(group, wi + 2):
                continue  # "מידה" is checked with its number ("שלב 4" too)
            forms = list(word) + [f for f in _number_forms(word[0]) if f not in word]
            key = f"{name}_{gi}_l{wi}"
            params[key] = (_size_number(group, wi + 1) or "(^|\\D)" + re.escape(word[0]) + "(\\D|$)"
                           if word[0].isdigit()
                           # a number may touch a word ("ארוזות12 יח")
                           else "(^|[^א-תA-Za-z])(" + "|".join(re.escape(f) for f in forms) + ")")
            others.append(f"{column} ~* %({key})s")
        cases.append(f"CASE WHEN {' AND '.join(others)} THEN 0 ELSE 1 END" if others else "0")
    return f"LEAST({', '.join(cases)})" if cases else "0"


def _find_rows(groups, city, chain, store_ids, limit, fuzzy, excludes=None, by_size=False):
    params = {"chain": chain, "city": city, "store_ids": store_ids, "limit": limit}
    # by_size: cheapest per liter/kg first (unknown sizes last), so big packs
    # that are cheaper per kilo are not cut by the limit.
    own = _match_sql(groups, ["p.item_name", "p.manufacturer"], params, fuzzy=fuzzy,
                     code_col="p.item_code", excludes=excludes)
    # Barcode aliases: a product whose name in ANY chain matches is found in
    # every chain, under each chain's own name ("אקסל" finds "XL" and back).
    other = _match_sql(groups, ["q.item_name", "q.manufacturer"], params, "q", fuzzy=fuzzy,
                       code_col="q.item_code", excludes=excludes)
    match = (f"({own} OR p.item_code IN (SELECT q.item_code FROM products q "
             f"WHERE length(q.item_code) >= 8 AND q.item_code !~ {SHOP_CODES} AND {other} "
             f"GROUP BY q.item_code HAVING {BORROW_OK.replace('a.', 'q.')}))")
    # A row found only through another chain's name ranks as a side match.
    # The fit is the median over the barcode's names in every chain (the
    # worse on a tie), as in compare_basket: "ביצים דק (נודלס)" is
    # "אטריות ביצים" elsewhere, so it is not ranked as eggs.
    rank_q = _rank_sql(groups, "q.item_name", params, "rq", lift=False)
    # The barcode's consensus over chains, once per barcode found (not once
    # per product or store row: that made a search take 40 s).
    consensus = f"""codes AS MATERIALIZED (SELECT DISTINCT item_code FROM hit
                                   WHERE length(item_code) >= 8 AND item_code !~ {SHOP_CODES}),
        cf AS MATERIALIZED (
            SELECT k.item_code, k.fit, k.size FROM codes h CROSS JOIN LATERAL (
                SELECT h.item_code, coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY {rank_q} DESC)
                                    FILTER (WHERE {rank_q} < 2),
                                2) AS fit,
                       CASE WHEN count(*) > 2 THEN barcode_size(h.item_code) END AS size
                FROM products q WHERE q.item_code = h.item_code
                HAVING count(*) > 1) k)"""
    # The size most chains give the barcode (-1 = most give none): one chain's
    # "30 ג" (30 rolls) or eggs in grams must not set the size.
    size = f"(CASE WHEN cf.size IS NULL THEN {SIZE_SQL} WHEN cf.size > 0 THEN cf.size END)"
    rank = (f"(CASE WHEN {own} THEN GREATEST(coalesce(cf.fit, {_rank_sql(groups, 'p.item_name', params)}),"
            f" {_lift_sql(groups, 'p.item_name', params, 'lf')}) ELSE 1 END)")
    stale = "p.seen_on < current_date - 2"
    def by_chain():
            return query(
                f"""WITH hit AS MATERIALIZED (
                        SELECT c.name AS chain_name, p.chain_id, p.item_code, p.item_name,
                               p.manufacturer, p.quantity, p.unit_qty, {MIN_PRICE} AS min_price,
                               p.max_price, p.seen_on, p.stores_count, p.is_weighted
                        FROM products p JOIN chains c USING (chain_id)
                        WHERE {CHAIN_FILTER} AND {match} AND NOT (p.chain_id = ANY(%(split_ids)s))
                          AND p.max_price > 0.1),
                    {consensus}
                    SELECT p.chain_name, p.item_code, p.item_name, p.manufacturer,
                           p.quantity, p.unit_qty, pp.psize AS size, p.min_price, p.max_price,
                           p.seen_on AS price_date,
                           round(p.min_price * 1000 / NULLIF({_pack_size_sql("p.item_name", "pp.psize", fields=FIELD_SIZE, weighted="coalesce(p.is_weighted, false)")}, 0), 2)
                               AS price_per_liter_or_kg,
                           p.stores_count AS stores, pp.prank AS fit,
                           CASE WHEN {stale} THEN true END AS stale
                    FROM hit p LEFT JOIN cf USING (item_code)
                    CROSS JOIN LATERAL (SELECT {size} AS psize, {rank} AS prank) pp
                    -- fresh prices first, as in compare_basket
                    ORDER BY fit, {stale}, {"price_per_liter_or_kg NULLS LAST, " if by_size else ""}p.min_price,
                             p.item_name LIMIT %(limit)s""",
                params,
            )
    def by_store(only_split=False):
            return query(
            f"""WITH hit AS MATERIALIZED (
                    SELECT {CHAIN_NAME} AS chain_name, p.chain_id, p.item_code,
                           min(p.item_name) AS item_name, min(p.manufacturer) AS manufacturer,
                           min(p.quantity) AS quantity, min(p.unit_qty) AS unit_qty,
                           bool_or(p.is_weighted) AS is_weighted, min(x.agorot) AS lo, max(x.agorot) AS hi, max(p.seen_on) AS seen_on,
                           bool_or({stale}) AS stale, count(*) AS stores,
                           (array_agg(s.name || ', ' || coalesce(s.city, '') ORDER BY x.agorot))[1]
                               AS cheapest_store,
                           array_remove(array_agg(DISTINCT s.sub_chain), NULL) AS sub_chains
                    {STORE_PRICES}
                    WHERE {CHAIN_FILTER} AND {CITY_FILTER} AND {STORE_FILTER} AND {match}
                      AND (NOT %(only_split)s OR p.chain_id = ANY(%(split_ids)s))
                    GROUP BY {CHAIN_NAME}, p.chain_id, p.item_code),
                {consensus}
                SELECT p.chain_name, p.item_code, p.item_name, p.manufacturer, p.quantity,
                       p.unit_qty, pp.psize AS size,
                       p.lo / 100.0 AS min_price, p.hi / 100.0 AS max_price,
                       round(p.lo * 10.0 / NULLIF({_pack_size_sql("p.item_name", "pp.psize", fields=FIELD_SIZE, weighted="coalesce(p.is_weighted, false)")}, 0), 2)
                           AS price_per_liter_or_kg,
                       p.seen_on AS price_date, p.stores, p.cheapest_store, p.sub_chains,
                       pp.prank AS fit, CASE WHEN p.stale THEN true END AS stale
                FROM hit p LEFT JOIN cf USING (item_code)
                CROSS JOIN LATERAL (SELECT {size} AS psize, {rank} AS prank) pp
                ORDER BY fit, p.stale, {"price_per_liter_or_kg NULLS LAST, " if by_size else ""}p.lo,
                         p.item_name LIMIT %(limit)s""",
            params | {"only_split": only_split},
        )

    params["split_ids"] = _split_chain_ids()
    if city or store_ids or _sub_chains_named(chain)[0]:
        return by_store()
    # No area: one row per chain from the packed prices, except for chains
    # with sub-chains shown apart (Shufersal), whose rows come per sub-chain.
    rows = by_chain() + (by_store(only_split=True) if params["split_ids"] else [])
    rows.sort(key=lambda r: (r["fit"], bool(r["stale"]),
                             r["price_per_liter_or_kg"] is None if by_size else 0,
                             (r["price_per_liter_or_kg"] or 0) if by_size else 0,
                             r["min_price"], r["item_name"] or ""))
    return rows[:limit]


@mcp.tool(annotations=READ)
def find_products(
    query_text: str,
    city: str | None = None,
    chain: str | None = None,
    store_ids: list[int] | None = None,
    limit: int = 300,
    sort_by: str = "price",
) -> dict:
    """Broad lexical search. Returns every product whose name or manufacturer
    contains the words, with prices; YOU (the model) must then filter the rows.

    How it works: the text is split into words; a leading Hebrew prefix letter
    (ה ו ב ל מ ש כ) is dropped from words of 4+ letters ("בשמן" -> "שמן");
    each word is matched as a substring of the product name or manufacturer
    (all words must match). Each word also matches its saved aliases (e.g.
    "אקסל" also finds "XL"); `searched` shows what was actually looked for.
    Separate alternatives with "|" to search them all at once, e.g.
    "אקסל | XL | משקה אנרגיה" or "שמן קנולה | שמן חמניות". A word starting
    with "-" leaves out names containing it ("שמן -שמנת"); a barcode matches
    that item code. If nothing matches
    exactly, similar spellings are tried (match="fuzzy"). No meaning-based
    matching, no ranking by relevance.

    Expect irrelevant rows: "טונה" also returns "פילטונה" and any name that
    merely contains those letters, and names are abbreviated by the chains.
    Read the names and keep only what the user asked for. Read `hint`: it says
    when results were cut by the limit or look incomplete. Products can have
    other names (a brand without the word, English, spelling variants): search
    again with the brand, English spelling or a shorter word, and when you find
    the product under another name call add_alias so it is found next time.

    Use one or two short base words ("טונה", not "טונה בשמן קנולה 4 יחידות").
    Optional area: city, chain, store_ids (store ids are per chain, so pass
    chain with them). One row per chain and product: lowest and highest price
    in the area (or everywhere), number of stores and the cheapest store.
    Order: best `fit` first (0 = the name starts with the whole word, e.g.
    "שמן קנולה" for "שמן"; 0.5 = its first word only starts with it, e.g.
    "שמנת"; 1 = a later word starts with it; 2 = only inside a word, e.g.
    "סרדינים בשמן"; judged over the barcode's names in all chains), then cheapest, up to `limit` rows. Chains cut long
    names (Rami Levy keeps 20 letters): `size` is the package size in ml or
    grams (from the name or the quantity fields, null if unknown) and
    price_per_liter_or_kg compares packs of different sizes (a size is the one most chains give the
    barcode; for jars and cans the full net weight, not the drained weight). sort_by="size_price"
    orders by price per liter/kg instead (unknown sizes last), so big packs
    that are cheaper per kilo are not cut off. Then use get_prices for every
    store. Rows carry price_date ("stale": true when older than 2 days: tell the
    user the date), and sub_chains (e.g. "יש חסד") when an area is given."""
    text, excludes = _excludes(query_text)
    groups = _expand(text)
    searched = [" ".join("/".join(alts) for alts in g) for g in groups]
    if not groups:
        return {"searched": [], "match": "none", "results": [],
                "hint": "Empty query: give one short base word, e.g. \"טונה\"."}
    limit = _limit(limit)
    by_size = sort_by == "size_price"
    rows = _find_rows(groups, city, chain, store_ids, limit, False, excludes, by_size)
    mode = "exact"
    if not rows:
        rows = _find_rows(groups, city, chain, store_ids, limit, True, excludes, by_size)
        mode = "fuzzy" if rows else "none"
    where = " in this area" if (city or store_ids or chain) else ""
    if mode == "none":
        hint = (f"Nothing found{where}, not even similar spellings. Try a shorter base word, "
                "the brand, English spelling, or several alternatives with \"|\"; "
                + ("or drop the city/chain filter. " if where else "") + FUZZY_HINT)
    elif mode == "fuzzy":
        hint = ("No exact match; these rows only have SIMILAR spellings, so check every name. "
                "If one is what the user meant, " + FUZZY_HINT)
    elif len(rows) >= limit:
        hint = (f"Cut at limit={limit}; there are more rows. Add a second word, a city or "
                "chain, or raise limit (max 500). Rows are ordered by fit (0 = the name starts "
                "with the word, 1 = a later word, as for a brand), then cheapest"
                + (" per liter/kg." if by_size else "; sort_by=\"size_price\" puts the "
                   "cheapest per liter/kg first, so big packs are not cut."))
    elif len(rows) < 5:
        hint = (f"Only {len(rows)} rows. The product may also be listed under another name: "
                "try the brand, English spelling, a shorter word, or alternatives with \"|\". "
                + FUZZY_HINT)
    else:
        hint = None
    return {"searched": searched, "match": mode, "count": len(rows), "hint": hint,
            "results": rows}


@mcp.tool(annotations=WRITE)
def add_alias(word: str, alias: str) -> dict:
    """Save another name of a search word, for everyone: after
    add_alias("אקסל", "XL") a search for "אקסל" also finds names with "XL".
    Use it when you found a product under a name the search missed (a brand
    in English, a spelling variant, an abbreviation the chain uses). `word` is
    one word, or a phrase of up to 3 words that is another name of a whole
    phrase ("נייר אלומיניום" = "רדיד אלומיניום": a search or basket line of
    exactly that phrase also finds the other); `alias` is the text that
    appears in product names. Works both ways when the alias is one word, or
    when both are phrases."""
    word = " ".join(word.strip().lower().split())
    alias = " ".join(alias.strip().split())
    if (not word or not alias or len(word.split()) > 3 or len(word) > 40 or len(alias) > 60
            or (" " in word and len(alias.split()) > 3)):
        raise ToolError("word must be one word (or a phrase of up to 3 words) and alias a short text")
    if word == alias.lower():
        raise ToolError("word and alias are the same")
    if " " in word and current_user.get() == GUEST:
        # one wrong phrase changes many baskets, both ways
        raise ToolError("A phrase alias needs an API key (ask the server's owner); "
                        "one-word aliases are open to everyone.")
    pairs = [(word, alias)]
    if " " not in alias or " " in word:
        pairs.append((alias.lower(), word))
    for term, other in pairs:
        query("""INSERT INTO search_aliases (term, alias, added_by)
                 VALUES (%(t)s, %(a)s, %(by)s) ON CONFLICT DO NOTHING""",
              {"t": term, "a": other, "by": current_user.get()}, write=True)
    return {"saved": [f"{t} -> {a}" for t, a in pairs]}


@mcp.tool(annotations=READ)
def list_aliases(word: str | None = None) -> list[dict]:
    """Saved aliases (other names) used by find_products, optionally for one word."""
    return query(
        """SELECT term AS word, alias, added_by, added_at FROM search_aliases
           WHERE %(w)s::text IS NULL OR term = lower(%(w)s) OR lower(alias) = lower(%(w)s)
           ORDER BY term, alias LIMIT 500""",
        {"w": word.strip() if word else None},
    )


@mcp.tool(annotations=DELETE)
def remove_alias(word: str, alias: str) -> dict:
    """Delete a wrong alias (owner's key only), in both directions."""
    _require_admin()
    rows = query(
        """DELETE FROM search_aliases
           WHERE (term = lower(%(w)s) AND lower(alias) = lower(%(a)s))
              OR (term = lower(%(a)s) AND lower(alias) = lower(%(w)s))
           RETURNING term""",
        {"w": word.strip(), "a": alias.strip()}, write=True,
    )
    return {"removed": len(rows)}


BASKET_QTY = re.compile(r"^\s*(\d{1,2})\s*[*xX×]\s*")
# Same units as the item_size() SQL function: a size written in a line.
SIZE_RE = re.compile(
    r"(\d+(?:\.\d+)?)\s*(מיליליטר|ליטרים|ליטר|קילוגרם|קילו|גרם|מ\"ל|מ'ל|מל|ק\"ג|ק'ג|קג|גר|ל'|ג'|ל|ג)(?![א-ת])")
SIZE_THOUSANDS = {"ליטר", "ליטרים", "ל", "ל'", "קילוגרם", "קילו", 'ק"ג', "ק'ג", "קג"}
SIZE_SQL = "item_size(p.item_name, p.quantity, p.unit_qty)"
# the size from the chain's quantity fields alone
FIELD_SIZE = "item_size('', p.quantity, p.unit_qty)"


def _line_size(text: str) -> tuple[str, float | None]:
    """Split "מיץ ענבים 1 ליטר" into ("מיץ ענבים", 1000.0)."""
    m = SIZE_RE.search(text)
    if not m:
        return text, None
    size = float(m.group(1)) * (1000 if m.group(2) in SIZE_THOUSANDS else 1)
    return (text[:m.start()] + " " + text[m.end():]).strip(), size


def _pack_size_sql(name: str, size: str, cnt: str = "NULL::int", fields: str = "NULL::numeric",
                   weighted: str = "false") -> str:
    """The whole pack's size for price per liter/kg: "4*140" with size 140
    is 560 g; a size already of the whole pack (560) stays; "100*10ג" (10 of
    100 g) with the count (10) read as its size is 1000 g."""
    # a count word ("רביעיית ... 140 גרם") with a one-unit size under 400 g/ml
    words = (f"CASE WHEN {name} ~ 'רביעי' THEN 4 WHEN {name} ~ 'שלישי' THEN 3 "
             f"WHEN {name} ~ 'שישי' THEN 6 END")
    return (f"(SELECT CASE "
            # sold by weight: the price is already per kg ("(6.5 ק\"ג)" is the wheel)
            f"WHEN {weighted} THEN 1000 "
            # the chain's size fields and the name disagree ("12X250 ג", 500 g)
            f"WHEN {fields} > 0 AND {size} > 0 AND {fields} NOT BETWEEN 0.9 * {size} AND 1.1 * {size} "
            f"AND (m IS NULL OR {fields} NOT BETWEEN 0.9 * u * k AND 1.1 * u * k) THEN NULL "
            f"WHEN m IS NOT NULL AND {size} BETWEEN 0.9 * u AND 1.1 * u "
            f"THEN {size} * k "
            f"WHEN m IS NOT NULL AND u >= 10 AND {size} = k THEN u * k "
            # the whole pack ("4*140" at 560) stays; another size than the
            # name's ("12X250" at 500 g) is a wrong field: no price per kg
            f"WHEN m IS NOT NULL AND {size} BETWEEN 0.9 * u * k AND 1.1 * u * k THEN {size} "
            f"WHEN m IS NOT NULL THEN NULL "
            # kilos or litres in the name ("(6.5 ק\"ג)") other than the size: the same
            f"WHEN w IS NOT NULL AND {size} NOT BETWEEN 0.9 * w AND 1.1 * w THEN NULL "
            # a pack with a count ("שלישיית", "6 יח", or a count in other chains'
            # names) but no "N*S": its size may be one unit or the whole pack,
            # so no price per kg rather than one several times off
            f"WHEN m IS NULL AND ({words} IS NOT NULL OR {cnt} > 1 "
            f"OR {name} ~ '(?<![0-9.])([2-9]|1[0-9]|2[0-9]|30)\\s*(יח|יחידות)(?![א-ת])') THEN NULL "
            f"ELSE {size} END "
            f"FROM (SELECT m, (regexp_match({name}, "
            f"'(?<![0-9.])(\\d{{1,2}}(?:\\.\\d+)?)\\s*(ק\"ג|קג|קילו|ליטר)'))[1]::numeric * 1000 AS w, "
            # one unit: the larger number ("4*140", "100*10"); litres when small
            f"CASE WHEN m IS NOT NULL THEN CASE WHEN m[3] IS NOT NULL AND m[2]::numeric < 10 "
            f"THEN m[2]::numeric * 1000 ELSE greatest(m[1]::numeric, m[2]::numeric) END END AS u, "
            f"CASE WHEN m IS NOT NULL THEN CASE WHEN m[3] IS NOT NULL AND m[2]::numeric < 10 "
            f"THEN m[1]::numeric ELSE least(m[1]::numeric, m[2]::numeric) END END AS k "
            f"FROM regexp_match({name}, "
            f"'(?:^|[^0-9.])(\\d{{1,3}}(?:\\.\\d+)?)\\s*[*xX]\\s*(\\d+(?:\\.\\d+)?)\\s*(ליטר|ל(?![א-ת]))?') AS m) pk)")


def _per_unit(agorot: int, size) -> float | None:
    """Price per liter or kg."""
    return round(agorot / 100 * 1000 / float(size), 2) if size else None


@mcp.tool(annotations=READ)
def compare_basket(
    items: list[str],
    city: str | None = None,
    chain: str | None = None,
    store_ids: list[int] | None = None,
    max_stores: int = 10,
) -> dict:
    """Compare a shopping basket between stores. Use this, not sums you add up
    yourself, for "where is my basket cheapest".

    items: one entry per basket line, written like a find_products search:
    short words, "|" between other names, "-word" to leave names out,
    or a barcode. Prefix "2*" for a quantity. Write the size when it matters
    ("מיץ ענבים 1 ליטר", "מיונז 500 גרם"). Example:
    ["2*חלב 3% 1 ליטר", "נייר מגבת | מגבת רב שימושית", "שמן קנולה 1 ליטר",
     "מיונז", "7290000433103"]. Give city, chain or store_ids (required).

    Size: every line is compared at ONE size in all stores - the size you
    wrote, otherwise the size most stores carry (shown as `size` in
    `line_sizes`, ml or grams). Products within -25%/+30% of it count; a store
    that has the product only in other sizes is missing that line. Products
    whose size is unknown (size null) count too: check their names.

    For every store it then takes, for each line, the cheapest product among
    those that fit best: names that START with the line's first word ("שמן
    קנולה" for "שמן") beat names that only contain it ("סרדינים בשמן").
    Stores are ranked by total ONLY among stores that have every line
    (`full_baskets`); a store whose line matched only that weaker way (while
    other stores match it fully) goes to `baskets_to_check` instead; stores missing lines are listed apart in
    `partial_baskets` with what is missing, and never ranked against full ones.
    A line's `matched_name` is another chain's name of the same barcode, given
    when the store's own name lacks the line's words (cut off or worded apart).
    `cheapest_per_line` shows the lowest price of each line among the stores'
    picks, leaving out picks marked check or of another size.

    Still check item_name and size in `lines`; if a line picks the wrong
    thing, call again with more words, "-word", a size or a barcode. Lines in
    `not_found` matched nothing in the area: search them with find_products
    (`not_found_try` gives shorter words for long lines: every word must match).
    Shelf prices, without promotions."""
    return _basket_kinds(items, city, chain, store_ids, max_stores)


_KIND_META = ("other words", "usual price of the line's products",
              "of the stores with the cheapest pick", "price of products named just the line")


def _basket_kinds(items, city, chain, store_ids, max_stores) -> dict:
    """A line whose cheap end is another kind ("נייר טואלט" -> wet wipes, under
    the line's usual price): each store gets the product without that word
    instead; a store with only that kind, or a pick still far under the usual
    price (cut paper), goes to baskets_to_check. Judged by ambiguous_lines."""
    res = _compare_basket(items, city, chain, store_ids, max(int(max_stores), 30))
    amb = res.get("ambiguous_lines") or {}
    redo = {}
    for raw in items:
        d = amb.get(raw)
        if not d or "usual price of the line's products" not in d or " -" in f" {raw}":
            continue
        word = next((k for k in d if k not in _KIND_META), "")
        if word and word not in raw:
            redo[raw] = (word, float(d["usual price of the line's products"]))
    if not redo:
        return _trim_basket(res, max_stores)
    med = lambda v: sorted(v)[len(v) // 2] if v else None  # noqa: E731
    alt = {}
    for raw, (word, usual) in list(redo.items()):
        mine = sorted((l["price"], l.get("item_name") or "")
                      for st in res["full_baskets"] + res["baskets_to_check"]
                      for l in st["lines"] if l["item"] == raw)
        old = med([p for p, _ in mine])
        # every cheap kind at the cheap end at once ("חתוך" and "לח" for
        # "נייר טואלט" in Jerusalem)
        cheap = mine[:min(30, max(10, len(mine) // 2))]
        groups: dict = {}
        for p, nm in cheap:
            groups.setdefault(_next_word(raw, nm), []).append(p)
        words = [word] + [w for w, v in groups.items()
                          if w and w != word and w not in raw and len(v) >= 3
                          and med(v) * 1.4 <= usual]
        # products of a known weight or volume (apples, potatoes by the kilo)
        # are compared by size; this is for lines sold by count (paper, eggs)
        sized_old = [l.get("size") is not None
                     for st in res["full_baskets"] + res["baskets_to_check"]
                     for l in st["lines"] if l["item"] == raw]
        if sum(sized_old) * 2 >= len(sized_old):
            del redo[raw]
            continue
        for _ in range(2):
            r2 = _compare_basket([raw + "".join(f" -{w}" for w in words)], city, chain,
                                 store_ids, 10 ** 6, cap=10 ** 6, floors=[round(usual * 50)])
            picks = {(st["chain_id"], st["store_id"]): st["lines"][0]
                     for st in r2["full_baskets"] + r2["baskets_to_check"]}
            # a second cheap kind once the first is left out ("לח" after "חתוך")
            c2 = sorted((l["price"], l.get("item_name") or "") for l in picks.values())
            c2 = c2[:min(30, max(10, len(c2) // 2))]
            g2: dict = {}
            for p, nm in c2:
                g2.setdefault(_next_word(raw, nm), []).append(p)
            more = [w for w, v in g2.items() if w and w not in raw and w not in words
                    and len(v) >= 3 and len(v) * 3 >= len(c2) and med(v) * 1.4 <= usual]
            if not more:
                break
            words = words + more
        new = med([l["price"] for l in picks.values()])
        first = raw.split()[0][:3]
        starts = [bool(re.match(r"[^א-ת]*" + re.escape(first), l.get("item_name") or ""))
                  for l in picks.values()]
        # keep the swap only when the picks clearly move up to the usual price
        # (wet 7.90 -> dry 21.90), and the products are still named by the
        # line: two kinds at near prices (apples, potatoes) or a puree named
        # "פרינוק ... תפוח" mean the left-out word was a meaning of the line
        if (new is None or old is None or new < 1.5 * old or abs(new - usual) >= abs(old - usual)
                or sum(starts) * 2 < len(starts)):
            del redo[raw]
            continue
        redo[raw] = ('", "'.join(words), usual)
        for key, l in picks.items():
            alt[(raw,) + key] = l
    if not redo:
        return _trim_basket(res, max_stores)
    full, unsure = [], []
    n_full = len(res["full_baskets"])
    for st in res["full_baskets"] + res["baskets_to_check"]:
        for k, l in enumerate(st["lines"]):
            if l["item"] not in redo:
                continue
            word, usual = redo[l["item"]]
            new = alt.get((l["item"], st["chain_id"], st["store_id"]))
            if new is not None:
                new = {**new, "item": l["item"], "qty": l["qty"],
                       "line_total": round(new["price"] * l["qty"], 2)}
                new.pop("check", None)
                new.pop("check_reason", None)
                if new["price"] < 0.5 * usual:
                    new["check"] = True
                    new["check_reason"] = (f"{new['price']} is under half of the usual price "
                                           f"{usual} of this line's products: maybe another kind")
                st["lines"][k] = new
            else:
                l["check"] = True
                l["check_reason"] = (f'this store has only "{word}" for this line '
                                     "(another kind than the line?)")
        st["total"] = round(sum(l["line_total"] for l in st["lines"]), 2)
        st.pop("size_adjusted_total", None)
        chk = [l["item"] for l in st["lines"] if l.get("check")]
        if chk:
            st["check_lines"] = chk
            unsure.append(st)
        else:
            st.pop("check_lines", None)
            full.append(st)
    key = lambda st: (bool(st.get("stale")), st["total"])  # noqa: E731
    res["full_baskets"] = sorted(full, key=key)
    res["baskets_to_check"] = sorted(unsure, key=key)
    res["full_baskets_count"] += len(full) - n_full
    for raw, (word, _) in redo.items():
        amb[raw]["picked"] = (f'products without "{word}"; stores with only that kind '
                              "are in baskets_to_check")
    # cheapest per line: from the baskets without a check
    for c in res.get("cheapest_per_line") or []:
        if c.get("item") in redo:
            picks = [(l, st) for st in res["full_baskets"] for l in st["lines"]
                     if l["item"] == c["item"]]
            if picks:
                b, st = min(picks, key=lambda x: (bool(x[1].get("stale")), x[0]["price"]))
                c.update({"price": b["price"], "item_name": b.get("item_name"),
                          "size": b.get("size"), "price_date": b.get("price_date"),
                          "store": f'{st["chain_name"]} - {st["store_name"]}',
                          "sub_chain": st.get("sub_chain")})
    hint = res["hint"]
    if hint.startswith("WARNING: the first basket"):
        # rebuilt below for the lines that were not swapped
        hint = hint[hint.index('"נייר טואלט -לח"). ') + len('"נייר טואלט -לח"). '):]
    first = [f'"{l["item"]}" got "{l["item_name"]}"' for l in
             (res["full_baskets"][0]["lines"] if res["full_baskets"] else [])
             if l.get("ambiguous") and l["item"] not in redo and l.get("item_name")]
    if first:
        hint = ("WARNING: the first basket may not be what the user meant: " + "; ".join(first)
                + " (see ambiguous_lines). Ask the user, or call again with a second word or "
                "\"-word\". " + hint)
    res["hint"] = (f"Lines {', '.join(redo)}: the cheapest products were another kind "
                   f"({', '.join(chr(34) + w + chr(34) for w, _ in redo.values())}); stores got the product "
                   "without it (see ambiguous_lines). " + hint)
    return _trim_basket(res, max_stores)


def _trim_basket(res: dict, max_stores) -> dict:
    res["full_baskets"] = res["full_baskets"][:max(1, min(int(max_stores), 30))]
    res["baskets_to_check"] = res["baskets_to_check"][:5]
    return res


def _compare_basket(items, city, chain, store_ids, max_stores, cap: int = 30,
                    floors: list | None = None) -> dict:
    if not (city or chain or store_ids):
        raise ToolError("Give a city, chain or store_ids for the basket comparison.")
    if not items:
        raise ToolError("items is empty")
    if len(items) > 40:
        raise ToolError("At most 40 basket lines")
    params: dict = {"chain": chain, "city": city, "store_ids": store_ids,
                    "floors": [int(f) for f in floors] if floors else []}
    lines, selects, t_idx, t_size, c_idx, c_cnt = [], [], [], [], [], []
    negs: list[str] = []
    params["negs"] = negs
    alias_conds: list[str] = []
    alias_names: list[str] = []
    for i, raw in enumerate(items):
        m = BASKET_QTY.match(raw)
        qty = int(m.group(1)) if m else 1
        text, size = _line_size(raw[m.end():] if m else raw)
        # "טונה 4 יח", "נייר מגבת 6 גלילים": a pack count, not words to match ("4*140", "רביעיה")
        mc = re.search(r"(?<!\d)(\d{1,3})\s*(יח'?|יחידות|יחידה|גלילים|גליל)(?![א-ת])", text)
        mw = re.search(r"(?<![א-ת])(רביעי+ה|רביעי+ת|שישי+ה|שישי+ת|שלישי+ה|שלישי+ת|תריסר)(?![א-ת])", text)
        if mc or mw:
            c_idx.append(i)
            if mc:
                c_cnt.append(int(mc.group(1)))
            else:
                c_cnt.append(4 if mw.group(1).startswith("רב") else 6 if mw.group(1).startswith("שיש")
                             else 3 if mw.group(1).startswith("של") else 12)
            mm = mc or mw
            text = (text[:mm.start()] + " " + text[mm.end():]).strip()
        text, excludes = _excludes(text)
        groups = _expand(text)
        lines.append({"item": raw, "qty": max(qty, 1)})
        # "ללא אקונומיקה" is not "אקונומיקה"
        first_w = re.sub(r"[^א-תA-Za-z0-9]", "", (text.split() or [""])[0])
        negs.append(f"(ללא|בלי|נטול)[ -]*{first_w}" if len(first_w) >= 2 else "$^")
        if size:
            t_idx.append(i)
            t_size.append(size)
        if not groups:
            continue
        match = _match_sql(groups, ["p.item_name", "p.manufacturer"], params, f"b{i}",
                           code_col="p.item_code", excludes=excludes)
        rank = _rank_sql(groups, "p.item_name", params, f"r{i}")
        rank_q = _rank_sql(groups, "q.item_name", params, f"r{i}", lift=False)
        lift_p = _lift_sql(groups, "p.item_name", params, f"lf{i}")
        # The same barcode under another chain's name: chains cut long names
        # ("חיתולי פמפרס פרימיום" is "... מידה 4" elsewhere), so a line also
        # finds the barcodes whose name in any chain has all its words.
        other = _match_sql(groups, ["q.item_name", "q.manufacturer"], params, f"bq{i}",
                           code_col="q.item_code", excludes=excludes)
        # by another chain's product name only: a maker's name ("מחלבות")
        # there would bring every barcode of the maker
        other_name = _match_sql(groups, ["q.item_name"], params, f"bn{i}",
                                code_col="q.item_code", excludes=excludes)
        lift_q = _lift_sql(groups, "q.item_name", params, f"lf{i}")
        # a store's own name with its own size number ("שלב4+") is not
        # overruled by other chains' cut names ("שלב4")
        own_size = ("CASE WHEN p.item_name ~* '(מידה|שלב)[^0-9א-ת]{0,3}[0-9]' THEN 1 ELSE"
                    if any(_size_number(g, wi) for g in groups for wi in range(len(g))) else "")
        own_size_end = " END" if own_size else ""
        cons_forms = [(g[0][0], f) for g in groups if g and g[0] for f in _construct_form(g[0][0])]
        if cons_forms:
            full, form = cons_forms[0]
            params[f"cf_full{i}"] = "(^|[^א-ת])" + re.escape(full)
            # not named by the full word: by its form before a word, the singular,
            # or another chain's name ("ביצת הפתעה")
            # ...nor in any other chain ("חיתולי פמפרס" is "חיתולים פמפרס" elsewhere)
            cons_sql = f"(p.item_name !~ %(cf_full{i})s AND NOT coalesce(cf.has_full, false))"
            # (two chains or more: one chain's "ביצים שוקולד" is not enough)
            has_full = f"(count(*) FILTER (WHERE q.item_name ~ %(cf_full{i})s) >= 2)"
        else:
            cons_sql, has_full = "false", "false"
        alias_conds.append(other)  # all lines in one scan of products (alias)
        alias_names.append(other_name)
        ai = len(alias_conds)
        # Fresh produce sold by weight and named just the line ("מלפפון",
        # "עגבניה ארוזה") wins in a store over longer names ("מלפפונים
        # חמוצים", "עגבניות מרוסקות"). Packed goods (eggs) are not affected.
        exact = []
        for g in groups:
            words = [w[0] for w in g]
            exact.append(" ".join(words))
            # "תפוח אדמה" for the line "תפוחי אדמה"
            exact += [" ".join([f] + words[1:]) for f in _construct_singular(words[0])
                      if len(words) > 1]
            exact += [" ".join(words[:-1] + [f]) for f in _number_forms(words[-1])]
        params[f"x{i}"] = exact
        params[f"bc{i}"] = text.strip() if text.strip().isdigit() else None
        # (Names without the line's word at all, cut or worded apart, as
        # "נמס מיובש בהקפאה" for "קפה נמס", do not vote.)
        # The same barcode in every chain: one chain's name can mislead
        # ("ביצים דק 200 גר' (נודלס)" is "אטריות ביצים" elsewhere), so the fit
        # is the median over the chains' names (the worse one on a tie), and the
        # size is the one most chains give ("חלב 3% 500" is 500 ml elsewhere).
        # Matching products once (m), the other chains' names once per
        # barcode (cf), then each store's price.
        selects.append(
            f"""(WITH m{i} AS MATERIALIZED (
                    SELECT p.chain_id, p.item_code, p.item_name, p.quantity, p.unit_qty,
                           p.is_weighted, p.seen_on, p.store_ids, p.prices, p.min_price,
                           p.max_price, ac.ids, {PLAIN_NAME} AS plain, {rank} AS own,
                           {match} AS own_hit
                    FROM products p JOIN area_chain ac USING (chain_id)
                    -- found in the one scan of names (alias): by its own name, or by
                    -- another chain's name of the same barcode
                    WHERE p.store_ids && ac.ids
                      AND p.item_code IN (SELECT item_code FROM alias WHERE hit[{ai}] OR nhit[{ai}])
                      AND ((p.chain_id, p.item_code) IN
                              (SELECT chain_id, item_code FROM alias WHERE hit[{ai}])
                           OR length(p.item_code) >= 8 AND p.item_code !~ {SHOP_CODES} AND p.item_code IN
                              (SELECT a.item_code FROM alias a WHERE a.nhit[{ai}]
                               GROUP BY a.item_code HAVING {BORROW_OK}))),
                cf{i} AS MATERIALIZED (
                    SELECT c.item_code, z.fit, z.size, z.cnt, z.bmed, z.lift, z.mname, z.has_full
                    -- names with the line only inside a word never win: skip them
                    FROM (SELECT DISTINCT item_code FROM m{i}
                          WHERE length(item_code) >= 8 AND item_code !~ {SHOP_CODES}
                            AND (own < 2 OR NOT own_hit OR item_code = %(bc{i})s)) c
                    CROSS JOIN LATERAL (
                        SELECT coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY {rank_q} DESC)
                                    FILTER (WHERE {rank_q} < 2),
                                2) AS fit,
                               -- the size most chains give it (-1 = none): one chain's
                               -- unit fields or "30 ג" (rolls) must not set it
                               CASE WHEN count(*) > 2 THEN barcode_size(c.item_code) END AS size,
                               -- the pack count most chains' names give ("נביעות" alone
                               -- is "מים 6*1.5" elsewhere)
                               -- only when 2 or more names, and a third of them, give one
                               CASE WHEN count({COUNT_SQL.replace("p.", "q.")}) >= 2
                                     AND 3 * count({COUNT_SQL.replace("p.", "q.")}) >= count(*)
                                    THEN mode() WITHIN GROUP (ORDER BY {COUNT_SQL.replace("p.", "q.")})
                               END AS cnt
                               , percentile_disc(0.5) WITHIN GROUP (ORDER BY q.max_price) AS bmed
                               -- the line's other words in any chain's name of it
                               , min({lift_q}) AS lift
                               -- the name that has the line's words best (shown when
                               -- the store's own name lacks them)
                               , (array_agg(q.item_name ORDER BY {lift_q}, {rank_q},
                                            length(q.item_name) DESC))[1] AS mname
                               , {has_full} AS has_full
                        FROM products q WHERE q.item_code = c.item_code
                        HAVING count(*) > 1) z),
                -- each product's fit, size, count... once, then its store prices
                mp{i} AS MATERIALIZED (
                SELECT p.chain_id, p.item_code, p.item_name, p.quantity, p.is_weighted,
                       p.unit_qty, p.seen_on AS price_date, p.store_ids, p.prices, p.ids,
                       p.min_price, p.max_price,
                       (p.plain = ANY(%(x{i})s) AND p.is_weighted IS NOT FALSE) AS exact,
                       (p.plain = ANY(%(x{i})s)) AS plain_eq,
                       CASE WHEN p.plain = ANY(%(x{i})s) AND p.is_weighted IS NOT FALSE THEN 0
                            ELSE GREATEST(coalesce(cf.fit, p.own),
                                          LEAST({lift_p}, {own_size} coalesce(cf.lift, 1){own_size_end})) END AS fit,
                       (CASE WHEN cf.size IS NULL THEN {SIZE_SQL} WHEN cf.size > 0 THEN cf.size END)
                           AS size,
                       -- a fresh product sold by weight whose name starts with the line
                       (coalesce(p.is_weighted, false) AND p.own = 0) AS fresh,
                       -- sold by volume (true) or by weight (false): 230 ml of
                       -- iced coffee is not 200 g of coffee
                       {VOLUME_SQL} AS vol,
                       coalesce({COUNT_SQL}, cf.cnt) AS cnt, p.own AS own_fit,
                       cf.bmed,
                       CASE WHEN NOT p.own_hit OR {lift_p} > 0 THEN cf.mname END AS matched_name,
                       -- not named by the line's plural ("ביצי דג", "ביצת הפתעה")
                       {cons_sql} AS cons
                FROM m{i} p LEFT JOIN cf{i} cf USING (item_code))
                SELECT {i} AS idx, p.chain_id, p.item_code, p.item_name, p.quantity, p.is_weighted,
                       p.unit_qty, x.store_id, x.agorot, p.price_date, p.exact, p.plain_eq,
                       p.fit, p.size, p.fresh, p.vol, p.cnt, p.own_fit, p.bmed, p.matched_name, p.cons
                FROM mp{i} p
                CROSS JOIN LATERAL unnest(p.store_ids, p.prices) AS x(store_id, agorot)
                WHERE x.store_id = ANY(p.ids) AND x.agorot > 10
                  AND x.agorot * 10 >= {PRICE_MED})""")
    if not selects:
        raise ToolError("No search words in items")
    params |= {"t_idx": t_idx, "t_size": t_size, "c_idx": c_idx, "c_cnt": c_cnt}
    rows = query(
        f"""WITH area AS (
                SELECT s.chain_id, s.store_id FROM stores s JOIN chains c USING (chain_id)
                WHERE {CHAIN_FILTER} AND {CITY_FILTER}
                  AND (%(store_ids)s::int[] IS NULL OR s.store_id = ANY(%(store_ids)s))),
            area_chain AS (SELECT chain_id, array_agg(store_id) AS ids FROM area GROUP BY chain_id),
            -- every product whose name has a line's words, per line, in one
            -- scan of all names (each line's matches and its barcodes' names
            -- in other chains come from it)
            alias AS MATERIALIZED (
                SELECT q.chain_id, q.item_code, ARRAY[{", ".join(alias_conds)}] AS hit,
                       ARRAY[{", ".join(alias_names)}] AS nhit
                FROM products q
                WHERE {" OR ".join(alias_conds)}),
            cand AS ({" UNION ALL ".join(selects)}),
            -- a mere substring match ("סרדינים בשמן" for "שמן") only counts
            -- when no store has a real match
            fitting0 AS (
                SELECT * FROM (SELECT *, min(fit) OVER (PARTITION BY idx) AS best,
                                      bool_or(exact) OVER (PARTITION BY idx) AS any_exact
                               FROM cand) c
                WHERE fit <= greatest(best, 1)),
            -- share of the stores whose cheapest good match is sold by weight
            -- (fresh "פלפל"); stores that also sell fish by weight still pick
            -- a tuna can first, so tuna keeps its size
            -- "fresh line": half or more of the stores sell a product by weight
            -- whose name starts with the line ("פלפל אדום", "מלפפון"); then
            -- the line has no pack size and fresh wins over jars and spices.
            -- Tuna or olives, sold by weight in a few delis, stay packed lines.
            -- ...and only when the fresh price (per kg) is close to the packed
            -- one: cucumbers 8.90 a kg and a jar 7.90 are the same purchase;
            -- tuna at 50 a kg is a fish counter, not a 5.00 can.
            wprice AS (
                SELECT idx,
                       percentile_disc(0.5) WITHIN GROUP (ORDER BY agorot) FILTER (WHERE fresh)
                           AS fresh_med,
                       percentile_disc(0.5) WITHIN GROUP (ORDER BY agorot)
                           FILTER (WHERE NOT coalesce(is_weighted, false)) AS packed_med
                FROM fitting0 GROUP BY idx),
            wshare AS (
                SELECT z.idx, CASE WHEN wp.packed_med IS NULL
                                     OR wp.fresh_med <= 2 * wp.packed_med
                                   THEN avg(w::int) ELSE 0 END AS w_share
                FROM (SELECT idx, chain_id, store_id, bool_or(fresh) AS w
                      FROM fitting0 GROUP BY 1, 2, 3) z
                JOIN wprice wp USING (idx)
                GROUP BY z.idx, wp.packed_med, wp.fresh_med),
            fitting AS (SELECT f.*, ws.w_share, coalesce(f.is_weighted, false) AS wt
                        FROM fitting0 f JOIN wshare ws USING (idx)),
            given AS (SELECT * FROM unnest(%(t_idx)s::int[], %(t_size)s::numeric[]) AS g(idx, size)),
            target AS (
                -- no target size when most matches have none (eggs: "12 יח")
                -- when some stores sell a product named just the line
                -- ("מלפפון", by weight), the size comes from those only
                -- produce many stores sell by weight has no size ("פלפל": fresh
                -- by weight, or a jar)
                -- products sold by weight do not vote (their "size" is 1 kg)
                SELECT f.idx, coalesce(max(g.size), CASE
                       WHEN max(f.w_share) >= 0.5 THEN NULL
                       WHEN 2 * count(f.size) FILTER (WHERE f.fit = f.best AND NOT f.wt)
                            >= count(*) FILTER (WHERE f.fit = f.best AND NOT f.wt)
                       THEN mode() WITHIN GROUP (ORDER BY f.size)
                                FILTER (WHERE f.fit = f.best AND NOT f.wt)
                       END) AS size,
                       percentile_disc(0.5) WITHIN GROUP (ORDER BY f.agorot)
                           FILTER (WHERE f.fit = f.best) AS median0,
                       mode() WITHIN GROUP (ORDER BY f.vol)
                           FILTER (WHERE f.fit = f.best AND NOT f.wt AND f.vol IS NOT NULL) AS vol
                FROM fitting f LEFT JOIN given g USING (idx) GROUP BY f.idx),
            -- a line with no size whose products mostly give one pack count
            -- ("ביצים": 12) compares that count only
            cnt_n AS (
                SELECT idx, cnt, count(*) AS k,
                       sum(count(*)) FILTER (WHERE cnt IS NOT NULL) OVER (PARTITION BY idx) AS counted,
                       sum(count(*)) OVER (PARTITION BY idx) AS tot
                FROM fitting WHERE fit = best AND NOT wt GROUP BY idx, cnt),
            -- half of the products that give a count give this one, and a
            -- quarter or more give a count at all
            tcnt AS (
                SELECT * FROM unnest(%(c_idx)s::int[], %(c_cnt)s::int[]) AS gc(idx, cnt)
                UNION ALL
                (SELECT DISTINCT ON (idx) idx, cnt FROM cnt_n
                 WHERE cnt IS NOT NULL AND 2 * k >= counted AND 4 * counted >= tot
                   AND idx <> ALL(%(c_idx)s::int[])
                 ORDER BY idx, k DESC)),
            sized AS (
                SELECT f.*, t.size AS target_size, tc.cnt AS target_count, t.median0,
                       -- a count written in the line ("טונה 4 יח"): that count only,
                       -- and no size unless the line gives one too
                       CASE WHEN f.idx = ANY(%(c_idx)s::int[]) AND NOT f.wt
                                 AND f.cnt IS DISTINCT FROM tc.cnt
                                 -- a bare number equal to the count ("נייר טואלט רויאל 32")
                                 -- (10 or more: small bare numbers are often a percent,
                                 -- "בירה חזקה 6", "יוגורט אפרסק 3"; "1/12" is one of 12)
                                 AND NOT (f.cnt IS NULL AND tc.cnt >= 10
                                          AND f.item_name ~ ('(^|[^0-9.,%%/])' || tc.cnt || '([^0-9.,%%/]|$)'))
                                 THEN 2
                            WHEN f.idx = ANY(%(c_idx)s::int[]) AND f.idx <> ALL(%(t_idx)s::int[]) THEN 0
                            -- "ביצים" (eggs come by count, not size): a product not named
                            -- "ביצים" but by weight ("ביצי דג 200 גר", "ביצי הפתעה 3*20 גר")
                            -- is another product
                            WHEN f.cons AND t.size IS NULL AND f.size IS NOT NULL
                                 AND NOT f.wt THEN 2
                            WHEN t.size IS NULL
                                 AND tc.cnt IS NOT NULL AND f.cnt IS NOT NULL
                                 AND f.cnt <> tc.cnt AND NOT f.wt THEN 2
                            WHEN t.size IS NULL OR f.size IS NULL THEN 0
                            -- by volume on a line sold by weight (or the reverse)
                            WHEN f.vol IS NOT NULL AND t.vol IS NOT NULL
                                 AND f.vol <> t.vol AND NOT f.wt THEN 2
                            WHEN f.size BETWEEN t.size * 0.75 AND t.size * 1.3 THEN 0
                            ELSE 2 END AS size_class
                FROM fitting f JOIN target t USING (idx) LEFT JOIN tcnt tc USING (idx)),
            best AS (
                SELECT DISTINCT ON (idx, chain_id, store_id) *
                -- a product of the right size beats one whose size is unknown
                -- a line with no size that many stores sell by weight (fresh
                -- "פלפל"): a product sold by weight beats a jar
                FROM sized ORDER BY idx, chain_id, store_id, size_class,
                                    -- a name that says "without" the line's word
                                    coalesce(item_name ~ (%(negs)s::text[])[idx + 1], false),
                                    NOT exact,
                                    -- on a line with no size, a product named by the line's
                                    -- plural ("ביצים M") before "ביצי שוקולד"
                                    (cons AND target_size IS NULL),
                                    -- a cheap pick of unknown size on a line of a common
                                    -- size would go to check: another product first
                                    (size IS NULL AND target_size IS NOT NULL
                                     AND idx <> ALL(%(c_idx)s::int[])
                                     AND NOT coalesce(is_weighted, false)
                                     AND agorot < 0.75 * median0),
                                    -- a line whose cheap end is another kind: a product
                                    -- at a usual price first (regular paper, not cut)
                                    (agorot < coalesce((%(floors)s::int[])[idx + 1], 0)),
                                    NOT (coalesce(is_weighted, false)
                                         AND target_size IS NULL AND w_share >= 0.5), fit,
                                    -- a known size before an unknown one (160 g before
                                    -- a can of no size for "טונה 140 גרם"); a product
                                    -- sold by weight has no pack size: it is not
                                    -- "size unknown" (fresh pepper vs a jar)
                                    -- (only when the user wrote the size: on "פיתות 10 יח"
                                    -- a 10-pack of no size competes by price)
                                    (size IS NULL AND target_size IS NOT NULL
                                     AND idx = ANY(%(t_idx)s::int[])
                                     AND NOT coalesce(is_weighted, false)),
                                    -- the line's own size before a near one (500 g before
                                    -- 400 g), when the user wrote the size
                                    (idx = ANY(%(t_idx)s::int[]) AND size IS NOT NULL
                                     AND abs(size / target_size - 1) > 0.05),
                                    -- with no size written, the cheapest for its size (a
                                    -- 4*140 g tuna at 17.90 before 4*160 g at 22.90)
                                    -- (a count line compares packs of the count by
                                    -- price: a size may be one unit or the whole pack)
                                    (CASE WHEN size > 0 AND target_size > 0
                                               AND idx <> ALL(%(c_idx)s::int[])
                                          THEN agorot * target_size / size ELSE agorot END),
                                    agorot, item_name)
            , line_med AS (
                -- the line's median over ALL matching products in the area's
                -- stores, not only each store's cheapest: a cheap kind picked
                -- everywhere (wet toilet paper) cannot pull it down
                SELECT idx, percentile_disc(0.5) WITHIN GROUP (ORDER BY agorot) AS line_median,
                       percentile_disc(0.5) WITHIN GROUP (ORDER BY agorot) FILTER (WHERE exact)
                           AS plain_median
                FROM fitting WHERE fit = best GROUP BY idx)
            SELECT b.*, lm.line_median, lm.plain_median, {CHAIN_NAME} AS chain_name, s.name AS store_name,
                   s.city, s.address, s.sub_chain
            FROM best b JOIN line_med lm USING (idx) JOIN chains c USING (chain_id)
            LEFT JOIN stores s ON s.chain_id = b.chain_id AND s.store_id = b.store_id""",
        params,
    )
    n = len(lines)
    # Lines compared by pack count ("בירה 6 יח"): one unit's size per product.
    # Chains give a can (330), the whole pack (1980) or nothing ("6*330" in
    # the name); sizes and the ranking then compare one unit.
    cnt_idx = {r["idx"] for r in rows if r["target_count"] and r["target_size"] is None
               or r["idx"] in c_idx}
    # (only on lines that write the count; "ביצים" alone keeps its sizes)
    if set(c_idx) & cnt_idx:
        def _named_unit(r):
            """One unit's size written in the name: "4*140" -> 140, "100*10ג"
            (100 g x 10) -> 100, "6*1.5 ל" -> 1500. "4*1" (cut off) -> None."""
            m = re.search(r"(?<![\d.])(\d{1,3}(?:\.\d+)?)\s*[*xX]\s*(\d+(?:\.\d+)?)\s*(ליטר|ל(?![א-ת]))?",
                          r["item_name"] or "")
            if not m:
                return None
            a, b = float(m.group(1)), float(m.group(2))
            if m.group(3) and b < 10:
                return b * 1000
            u = max(a, b)  # the count is the smaller number
            return u if u >= 10 and min(a, b) < u else None

        def _unit(r, target=None):
            u = _named_unit(r)
            if u:
                return u
            # a pack let in by its bare number ("פיתות ... 10 *") has the line's count
            size, cnt = r["size"], r["cnt"] or r["target_count"]
            if not size:
                return None
            size = float(size)
            if cnt and cnt > 1 and target:
                # the whole pack (432 g of a 4-pack on a 160 g line) or one unit
                if 0.5 <= size / (cnt * target) <= 2 and not 0.75 <= size / target <= 1.33:
                    return size / cnt
            elif cnt and cnt > 1 and r["item_idx_named"]:
                if any(0.8 <= size / cnt / e <= 1.25 for e in r["item_idx_named"]):
                    return size / cnt
            return size
        named: dict = {}
        for r in rows:
            if r["idx"] in c_idx and _named_unit(r):
                named.setdefault(r["idx"], set()).add(_named_unit(r))
        # first pass: units from names and clear whole packs; the line's unit
        # from packs of the asked count
        units: dict = {}
        for r in rows:
            if r["idx"] in c_idx and not r["is_weighted"]:
                r["item_idx_named"] = named.get(r["idx"], set())
                r["unit_size"] = _unit(r)
                if r["unit_size"] and r["cnt"] == r["target_count"] and r["size_class"] != 2:
                    units.setdefault(r["idx"], []).append(round(r["unit_size"]))
        unit_target = {i: max(set(v), key=v.count) for i, v in units.items()}
        # second pass: a size near count x the line's unit is the whole pack
        for r in rows:
            if r["idx"] in unit_target and "unit_size" in r:
                r["unit_size"] = _unit(r, unit_target[r["idx"]])
            if r["idx"] in unit_target:
                if r.get("unit_size"):
                    r["pack_size"] = r["size"]
                    r["size"] = round(r["unit_size"], 1)
                r["target_size"] = unit_target[r["idx"]]
    targets = {r["idx"]: r["target_size"] for r in rows}
    # a pack count is compared (and shown) only on a line with no weight or volume
    target_counts = {r["idx"]: r["target_count"] for r in rows
                     if r["target_count"] and r["idx"] in cnt_idx}
    # Share of the stores with a line that sell a product named just the
    # line ("מלפפון"); when a quarter or more do, the others only have another kind.
    seen_l: dict = {}
    for r in rows:
        if r["size_class"] != 2:
            seen_l.setdefault(r["idx"], []).append(bool(r["exact"]))
    exact_share = {i: sum(v) / len(v) for i, v in seen_l.items()}
    other_size = {r["idx"] for r in rows if r["size_class"] == 2}
    unit_min: dict = {}
    for r in rows:
        if r["size"] and r["cnt"]:
            unit_min[r["idx"]] = min(unit_min.get(r["idx"], float(r["size"])), float(r["size"]))
    stores: dict = {}
    for r in rows:
        key = (r["chain_id"], r["store_id"])
        st = stores.setdefault(key, {
            "chain_name": r["chain_name"], "sub_chain": r["sub_chain"],
            "chain_id": r["chain_id"], "store_id": r["store_id"],
            "store_name": r["store_name"], "city": r["city"], "address": r["address"],
            "lines": {}, "other_sizes": []})
        if r["size_class"] == 2:  # only other sizes here
            st["other_sizes"].append(lines[r["idx"]]["item"])
            continue
        q = lines[r["idx"]]["qty"]
        st["lines"][r["idx"]] = {
            "item": lines[r["idx"]]["item"], "qty": q, "price": r["agorot"] / 100,
            "line_total": round(q * r["agorot"] / 100, 2), "item_name": r["item_name"],
            "item_code": r["item_code"], "size": r["size"],
            # another chain's name of this barcode, when this store's name
            # lacks the line's words (cut off, or other wording)
            **({"matched_name": r["matched_name"]}
               if r.get("matched_name") and r["matched_name"] != r["item_name"] else {}),
            # "4*160 גרם": the size is one unit's, the price the pack's
            # (a size already near count x the line's smallest unit is the whole pack)
            "price_per_liter_or_kg": _per_unit(
                r["agorot"], float(r["size"]) * (r["cnt"] or r["target_count"])
                if r.get("unit_size") and (r["cnt"] or r["target_count"])
                else float(r["size"]) * r["cnt"]
                if r["size"] and r["cnt"] and r["cnt"] > 1
                and float(r["size"]) < 0.75 * r["cnt"] * unit_min.get(r["idx"], float(r["size"]))
                and (r["target_count"] or re.search(r"\d\s*[*xX]\s*\d", r["item_name"] or ""))
                else r["size"]),
            **({"fresh_by_weight": True} if r["exact"] else {}),
            # within the -25%/+30% window but not the same size: say so
            **({"other_size_than_line": True} if r["size"] and r["target_size"]
               and abs(float(r["size"]) / float(r["target_size"]) - 1) > 0.05 else {}),
            **({"_weighted": True} if r["is_weighted"] else {}),
            "price_date": r["price_date"]}
        if (targets.get(r["idx"]) is None and exact_share.get(r["idx"], 0) >= 0.25
                and not r["exact"] and not r["plain_eq"]):
            # only for lines with no size to compare (fresh produce is sold
            # by weight): a sized line is already compared at one size
            # Other stores sell the plain product ("מלפפון"); here only
            # another kind of it ("מלפפון בחומץ").
            st["lines"][r["idx"]]["check"] = True
            st["lines"][r["idx"]]["check_reason"] = (
                "many stores here sell a product named just this line; this store "
                "only has another kind of it")
        elif (targets.get(r["idx"]) is None and float(r["w_share"] or 0) >= 0.5
              and not r["is_weighted"] and not r["exact"] and not r["plain_eq"]):
            st["lines"][r["idx"]]["check"] = True
            st["lines"][r["idx"]]["check_reason"] = (
                "many stores here sell this line by weight (fresh); this store "
                "only has a packed kind (a jar, a dried pack...)")
        elif (r["bmed"] and not r["is_weighted"] and r["agorot"] < 40 * float(r["bmed"])):
            # under 40% of the usual price of this barcode in the chains: maybe
            # a chain's typo (a 4-pack at 5.90), maybe a real deal
            st["lines"][r["idx"]]["check"] = True
            st["lines"][r["idx"]]["check_reason"] = (
                f"price far below this product's usual price in other chains "
                f"({float(r['bmed']):.2f}); maybe a chain's error")
        elif (r.get("unit_size") and r["target_size"]
              and not 0.75 <= float(r["unit_size"]) / float(r["target_size"]) <= 1.3):
            st["lines"][r["idx"]]["check"] = True
            st["lines"][r["idx"]]["check_reason"] = (
                "one unit of this pack is another size than the line's")
        elif ((r["idx"] in t_idx
               # a size most products give (not written): only a cheap pick of
               # unknown size may be a smaller pack (bread of no size is fine)
               or (r["target_size"] and r["idx"] not in c_idx and r.get("line_median")
                   and r["agorot"] < 0.75 * float(r["line_median"])))
              and r["size"] is None
              and not r["is_weighted"]):
            # the line is compared at a size (given, or most products'); this
            # product's size is unknown
            st["lines"][r["idx"]]["check"] = True
            st["lines"][r["idx"]]["check_reason"] = (
                f"the line is compared at size {float(r['target_size']):g}, and this product's "
                "size is unknown; read its item_name" if r["target_size"] else
                "the line gives a size, and this product's size is unknown; read its item_name")
        elif r["fit"] > r["best"] and not (
                r["idx"] in cnt_idx and r["cnt"] == r["target_count"]
                and min(r["own_fit"], r["fit"]) <= 1):
            # (on a pack-count line, a pack of the right count whose name, its
            # own or most chains', has the line as a word is the product:
            # "מאגדת 8 יופלה" is "יוגורט יופלה 8" elsewhere)
            # Other stores have a name that starts with the line ("ביצים
            # L"); here only a name that has it later ("אטריות ביצים"):
            # maybe the same product under a brand, maybe another product.
            st["lines"][r["idx"]]["check"] = True
    full, unsure, partial = [], [], []
    stale_stores = 0
    all_found = []  # each store's pick per line, for cheapest_per_line
    for st in stores.values():
        found = st.pop("lines")
        all_found.append((st, found))
        if not st["other_sizes"]:
            del st["other_sizes"]
        st["found"] = f"{len(found)}/{n}"
        total = round(sum(l["line_total"] for l in found.values()), 2)
        dates = [l["price_date"] for l in found.values() if l.get("price_date")]
        if dates:
            st["prices_date"] = min(dates)
            if date.fromisoformat(min(dates)) < date.today() - timedelta(days=2):
                st["stale"] = True  # the chain was not updated lately
                stale_stores += 1
        if len(found) == n:
            st["total"] = total
            st["lines"] = [found[i] for i in sorted(found)]
            check = [l["item"] for l in st["lines"] if l.get("check")]
            if check:
                st["check_lines"] = check
                unsure.append(st)
            else:
                full.append(st)
        else:
            st["missing"] = [lines[i]["item"] for i in range(n) if i not in found]
            st["total_of_found"] = total
            st["_n"] = len(found)
            partial.append(st)
    # A line with no size to compare (toilet paper, eggs) can decide the
    # ranking with a much smaller pack: a price under 40% of that line's
    # median price in the full baskets sends the basket to baskets_to_check.
    # every store's pick per line, whatever the other lines: judging a line
    # (ambiguous kinds, small packs) must not depend on the rest of the basket
    every = [{"chain_id": st["chain_id"], "store_id": st["store_id"],
              "lines": list(found.values())} for st, found in all_found]
    unsized_idx = [i for i in range(n) if i in targets and targets[i] is None]
    cheap_pack = set()
    line_median = {r["idx"]: r["line_median"] for r in rows}
    plain_median = {r["idx"]: r["plain_median"] for r in rows}
    for i in unsized_idx:
        item = lines[i]["item"]
        if line_median.get(i):
            for st in full + unsure:
                for l in st["lines"]:
                    # produce by weight is compared with produce by weight only
                    # other produce sold by weight or unit (lettuce) is left alone
                    if l.get("_weighted") and not l.get("fresh_by_weight"):
                        continue
                    m = plain_median.get(i) if l.get("fresh_by_weight") else line_median[i]
                    if not m:
                        continue
                    med = float(m) / 100
                    if l["item"] != item or l["price"] >= 0.4 * med:
                        continue
                    # picks of the same kind ("חסה ערבית") cost about the same:
                    # only a price well under them is a smaller pack
                    kind = _next_word(item, l.get("item_name"))
                    same = sorted(x["price"] for o in every for x in o["lines"]
                                  if x["item"] == item
                                  and _next_word(item, x.get("item_name")) == kind)
                    if len(same) >= 3 and l["price"] >= 0.5 * same[len(same) // 2]:
                        continue
                    if True:
                        l["check"] = True
                        l["check_reason"] = (f"{l['price']} is under 40% of the median price {med} "
                                             "of this line's products here: maybe a smaller pack")
                        cheap_pack.add(id(st))
    for st in full + unsure:
        if id(st) in cheap_pack:
            st["check_lines"] = [l["item"] for l in st["lines"] if l.get("check")]
    for st in [st for st in full if id(st) in cheap_pack]:
        full.remove(st)
        unsure.append(st)
    # equal totals: fewer lines of another size first, then fresher prices
    def order(st):
        other = sum(1 for l in st["lines"] if l.get("other_size_than_line"))
        # another size counts at its price scaled to the line's size
        # (400 g at 3.50 ranks as 500 g at 4.38); the total shown stays real
        rank_total = sum(
            l["line_total"] * (float(sizes_t[l["item"]]) / float(l["size"])
                               # only where the user wrote the size: otherwise the
                               # real total ranks (people pay the total)
                               if l.get("other_size_than_line") and l.get("size")
                               and sizes_t.get(l["item"]) and l["item"] in written_size
                               # only a near size: 640 g may be the whole 4-pack
                               # of a 160 g line
                               and 0.75 <= float(l["size"]) / float(sizes_t[l["item"]]) <= 1.3
                               else 1)
            for l in st["lines"])
        if round(rank_total, 2) != st["total"]:
            # what the ranking used: other sizes scaled to the line's size
            st["size_adjusted_total"] = round(rank_total, 2)
        day = str(st.get("prices_date") or "")[:10].replace("-", "")
        # stores with old prices after the fresh ones
        return (bool(st.get("stale")), round(rank_total, 2), other, -int(day) if day.isdigit() else 0)
    sizes_t = {lines[i]["item"]: targets[i] for i in range(n) if targets.get(i)}
    written_size = {lines[i]["item"] for i in t_idx}
    count_lines = {lines[i]["item"] for i in target_counts}
    full.sort(key=order)
    unsure.sort(key=order)
    for st in full + unsure + partial:
        for l in st.get("lines", []):
            l.pop("_weighted", None)
    partial.sort(key=lambda st: (-st["_n"], st["total_of_found"]))
    for st in partial:
        del st["_n"]
    cheapest: dict = {}
    for r in rows:
        if r["size_class"] == 2:
            continue
        # a product of the line's size and count before one whose size is
        # unknown ("גלידה 1 ליטר" is not "גלידה חמה 15 יח") or of another count
        k = (r["size_class"], r["size"] is None and r["idx"] in t_idx,
             bool(r["target_count"]) and r["cnt"] != r["target_count"], r["fit"], r["agorot"])
        if r["idx"] not in cheapest or k < cheapest[r["idx"]][0]:
            cheapest[r["idx"]] = (k, r)
    per_line = {i: {"item": lines[i]["item"], "price": r["agorot"] / 100,
                    "item_name": r["item_name"], "size": r["size"],
                    "store": f'{r["chain_name"]} - {r["store_name"]}', "sub_chain": r["sub_chain"]}
                for i, (_, r) in sorted(cheapest.items())}
    # the cheapest of the products the stores picked (as in the baskets),
    # leaving out picks marked check or of another size than the line's
    picks: dict = {}
    for st, found in all_found:
        for i, l in found.items():
            # another size only matters where the user wrote the size
            if l.get("check") or (l.get("other_size_than_line") and i in t_idx):
                continue
            key = (bool(st.get("stale")), l["price"])  # fresh prices first
            if i not in picks or key < picks[i][0]:
                picks[i] = (key, {"item": l["item"], "price": l["price"],
                                  "item_name": l["item_name"], "size": l.get("size"),
                                  "store": f'{st["chain_name"]} - {st["store_name"]}',
                                  "sub_chain": st.get("sub_chain"),
                                  "price_date": l.get("price_date"),
                                  **({"stale": True} if st.get("stale") else {})})
    picks = {i: v for i, (_, v) in picks.items()}
    per_line = [picks.get(i) or per_line[i] for i in sorted(set(per_line) | set(picks))]
    not_found = [lines[i]["item"] for i in range(n) if i not in targets]
    if not stores:
        hint = "No store in this area matched any line. Check the city name with find_stores."
    elif not full and unsure:
        hint = ("No store has every line without a doubt: the stores in baskets_to_check have "
                "every line, some of them (check_lines) to verify.")
    elif not full:
        hint = ("No store has every line. partial_baskets shows which lines each store is "
                "missing; search those lines with find_products and other names, or drop them.")
    else:
        hint = ("Ranked only stores that have every line, each line at the size in "
                "line_sizes. Check item_name and size of each line.")
    if unsure:
        hint += (" baskets_to_check: stores that have every line, but some lines "
                 "(check_lines, \"check\": true) only as a weaker name match, e.g. "
                 "\"אטריות ביצים\" for \"ביצים\". Read their item_name: if it is the same "
                 "product, the store belongs in the ranking; if not, it lacks the line. "
                 "cheapest_per_line leaves out those picks.")
    # Lines whose products mostly carry no size (eggs, paper towels): stores
    # may have picked different packs, so the ranking can mislead.
    unsized = [i for i in range(n) if i in targets and targets[i] is None]
    if unsized:
        hint += (" Sizes were NOT compared for: " + ", ".join(lines[i]["item"] for i in unsized)
                 + " (their names carry no size); a basket whose price for such a line is under 40% "
                 "of the usual one is moved to baskets_to_check. Check item_name of those lines in each store "
                 "(pack of 12 or 30, 4 or 8 rolls) before trusting the ranking, or write the "
                 "size in the line.")
    # A line that means two things ("תפוח": apples or "תפוח אדמה"): group the
    # stores' picks by the word after the line's words; two big groups = ask.
    # Judged on every store in the area, whatever max_stores is.
    line_med_ils = {i: float(m) / 100 for i, m in line_median.items() if m}
    plain_med_ils = {i: float(m) / 100 for i, m in plain_median.items() if m}
    unsized_set = set(unsized)
    weighted_pick = {(r["chain_id"], r["store_id"], r["idx"]): bool(r["is_weighted"]) for r in rows
                     if r["size_class"] != 2}
    ambiguous = {}
    for i, group in [(i, every) for i in range(n)]:
        if lines[i]["item"] in ambiguous:
            continue
        words = lines[i]["item"].split()
        nxt: dict = {}
        fresh_w: dict = {}
        for st in group:
            for l in st["lines"]:
                if l["item"] != lines[i]["item"] or not l.get("item_name"):
                    continue
                after = _next_word(lines[i]["item"], l["item_name"])
                nxt.setdefault(after, []).append(l["price"])
                fresh_w.setdefault(after, []).append(
                    bool(weighted_pick.get((st["chain_id"], st["store_id"], i))))
        total_l = sum(len(v) for v in nxt.values())
        big = sorted(((len(v), w) for w, v in nxt.items()
                      if w and len(v) >= max(3, 0.25 * total_l)), reverse=True)
        med = lambda v: sorted(v)[len(v) // 2]  # noqa: E731
        if len(big) >= 2:
            # two kinds at clearly different prices; brands or shapes of one
            # product (סוגת / לבן, pasta shapes) cost about the same
            prices = [med(nxt[w]) for _, w in big]
            # ...or one sold by weight and the other not ("בצל יבש" by the
            # kilo, "בצל ירוק" a bunch)
            kinds = {sum(fresh_w[w]) * 2 >= len(fresh_w[w]) for _, w in big}
            if (min(prices) and max(prices) / min(prices) >= 1.4) or len(kinds) == 2:
                ambiguous[lines[i]["item"]] = {w: c for c, w in big}
        elif big:
            # one next word ("תפוח אדמה") against many others ("תפוח עץ",
            # "תפוח ברשת"), at clearly different prices
            c1, w1 = big[0]
            rest = sorted(p for w, v in nxt.items() if w != w1 for p in v)
            mine = sorted(nxt[w1])
            if len(rest) >= max(3, 0.25 * total_l):
                m1, m2 = mine[len(mine) // 2], rest[len(rest) // 2]
                # only when that kind is the cheaper one: a dearer kind
                # ("עגבניות מגי") cannot quietly win a basket
                if m1 and m2 and m2 / m1 >= 1.5:
                    ambiguous[lines[i]["item"]] = {w1: c1, "other words": len(rest)}
                    if line_med_ils.get(i) and i in unsized_set:
                        ambiguous[lines[i]["item"]]["usual price of the line's products"] = \
                            line_med_ils[i]
            # most stores picked one kind ("נייר טואלט לח") that costs under
            # half of what the line's products usually cost: a cheap other
            # kind, not the usual product (no size compared on this line)
            lm = line_med_ils.get(i)
            if (lines[i]["item"] not in ambiguous and w1 and i in unsized_set
                    and c1 >= 0.5 * total_l and lm and mine[len(mine) // 2] < 0.5 * lm):
                ambiguous[lines[i]["item"]] = {w1: c1, "other words": len(rest),
                                               "usual price of the line's products": lm}
            # most stores picked one kind ("תפוח אדמה") while products named
            # just the line ("תפוח ברשת") exist here at a clearly other price
            pm = plain_med_ils.get(i)
            if (lines[i]["item"] not in ambiguous and w1 and i in unsized_set
                    and c1 >= 0.5 * total_l and pm and mine[len(mine) // 2]
                    and max(pm, mine[len(mine) // 2]) / min(pm, mine[len(mine) // 2]) >= 1.4):
                ambiguous[lines[i]["item"]] = {w1: c1, "other words": len(rest),
                                               "price of products named just the line": pm}
    # The wrong kind gathers among the cheapest stores (wet paper, potatoes
    # for "תפוח"): over the 30 cheapest full baskets, whatever max_stores is,
    # one kind picked by more than half that costs well under the line's
    # usual price is a warning too.
    # Judged on the 30 stores with the cheapest pick for this line alone, so
    # the verdict does not depend on the basket's other lines.
    for i in unsized:
        if lines[i]["item"] in ambiguous:
            continue
        picks = sorted((l["price"], l["item_name"]) for st in every for l in st["lines"]
                       if l["item"] == lines[i]["item"] and l.get("item_name"))
        # the cheap end: 30 stores, or half of them in a small city
        picks = picks[:min(30, max(10, len(picks) // 2))]
        groups30: dict = {}
        for price, name in picks:
            groups30.setdefault(_next_word(lines[i]["item"], name), []).append(price)
        tot = sum(len(v) for v in groups30.values())
        w1, v1 = max(((w, v) for w, v in groups30.items() if w), key=lambda x: len(x[1]),
                     default=("", []))
        lm = line_med_ils.get(i)
        if w1 and len(v1) * 2 > tot and lm and sorted(v1)[len(v1) // 2] * 1.4 <= lm:
            ambiguous[lines[i]["item"]] = {w1: len(v1), "of the stores with the cheapest pick": tot,
                                           "usual price of the line's products": lm}
    for st in full + unsure:
        for l in st["lines"]:
            if l["item"] in ambiguous:
                l["ambiguous"] = True  # details once, in ambiguous_lines
    if ambiguous:
        hint += (" ambiguous_lines: the stores picked clearly different products for these "
                 "lines (the word after the line's words, with the number of stores). Ask "
                 "the user or call again with a second word or \"-word\" (\"תפוח -אדמה\").")
    # The products each line got in the ranked stores: the cheapest match can
    # be another kind of the product ("נייר טואלט לח" for "נייר טואלט").
    shown = full[:max(1, min(int(max_stores), cap))]
    if shown:
        unknown = [l["item"] for l in shown[0]["lines"]
                   if l.get("size") is None and sizes_t.get(l["item"]) and not l.get("fresh_by_weight")]
        if unknown:
            hint += (" The first basket has a product of unknown size for: " + ", ".join(unknown)
                     + " (size null); read its item_name, it may be smaller (a mini pita) or larger.")
    # An agent may read only the start of the hint: when the first basket
    # got another kind for an ambiguous line, say it first.
    if shown and ambiguous:
        first = [f'"{l["item"]}" got "{l["item_name"]}"' for l in shown[0]["lines"]
                 if l.get("ambiguous") and l.get("item_name")]
        if first:
            hint = ("WARNING: the first basket may not be what the user meant: "
                    + "; ".join(first) + " (see ambiguous_lines). Ask the user, or call again "
                    "with a second word or \"-word\" (\"תפוח -אדמה\", \"נייר טואלט -לח\"). " + hint)
    variants = {}
    # the returned baskets' products first, then the rest by how many stores
    # got them (the shown few may all agree on a wrong kind)
    for st in full + unsure:
        for i, l in enumerate(st["lines"]):
            names = variants.setdefault(l["item"], {})
            if l.get("item_name"):
                c, lo = names.get(l["item_name"], (0, l["price"]))
                names[l["item_name"]] = (c + 1, min(lo, l["price"]))
    # most used first, with the number of stores that got it
    in_shown = {l.get("item_name") for st in shown + unsure[:5] for l in st["lines"]}
    out = {}
    for k, v in variants.items():
        if len(v) < 2:
            continue
        ranked = sorted(v.items(), key=lambda x: (x[0] not in in_shown, -x[1][0]))
        out[k] = {"products": [{"item_name": n, "stores": c, "lowest_price": lo,
                                **({"in_returned_baskets": True} if n in in_shown else {})}
                               for n, (c, lo) in ranked[:8]],
                  **({"more_products": len(ranked) - 8} if len(ranked) > 8 else {})}
    variants = out
    if variants:
        hint += (" line_variants lists the different products each line got in the stores "
                 "with every line: if one is another kind than the user meant (wet, pre-cut, diet...), "
                 "call again with \"-word\" in that line to leave it out (\"נייר טואלט -לח\").")
    if stale_stores:
        hint += (f" {stale_stores} stores have old prices (\"stale\": true, see prices_date): "
                 "their chain was not updated lately; they are ranked after the stores with "
                 "fresh prices. Tell the user the date and that today's price may differ.")
    if any(l.get("other_size_than_line") for st in full[:10] for l in st["lines"]):
        hint += (" Lines with other_size_than_line: true are a size other than the line's "
                 "(within -25%/+30%); for the ranking their price is scaled to the line's size "
                 "(total stays the real price; size_adjusted_total is the one ranked, only on lines whose size the user wrote). Check them before naming a winner.")
    if other_size:
        hint += (" Some stores have a line only in other sizes (`other_sizes`); write a size "
                 "in the line to compare another size.")
    return {"lines": [l["item"] for l in lines],
            "line_sizes": [{"item": lines[i]["item"], "size": targets.get(i),
                            **({"pack_count": target_counts[i]} if i in target_counts else {}),
                            **({"sizes_not_compared": True}
                               if i in unsized and i not in target_counts else {})}
                           for i in range(n)],
            "stores_with_matches": len(stores), "full_baskets_count": len(full), "hint": hint,
            "not_found": not_found,
            **({"not_found_try": {l: " ".join(l.split()[:2]) for l in not_found
                                  if len(l.split()) >= 3}}
               if any(len(l.split()) >= 3 for l in not_found) else {}),
            "full_baskets": shown, "line_variants": variants,
            **({"ambiguous_lines": ambiguous} if ambiguous else {}),
            "baskets_to_check": unsure[:5 if cap == 30 else cap],
            "partial_baskets": partial[:5], "cheapest_per_line": per_line}


@mcp.tool(annotations=READ)
def get_prices(
    item_codes: list[str],
    chain: str | None = None,
    city: str | None = None,
    store_ids: list[int] | None = None,
    limit: int = 200,
) -> list[dict]:
    """Current shelf price of the given item codes in every store that sells
    them, cheapest first. Filter by chain, city or store ids (store ids are
    per chain, so pass chain with them)."""
    return query(
        f"""SELECT p.item_code, p.item_name, p.manufacturer, p.quantity, p.unit_qty,
                   p.unit_of_measure, p.is_weighted, x.agorot / 100.0 AS price, p.seen_on AS price_date,
                   c.chain_id, {CHAIN_NAME} AS chain_name, s.sub_chain, x.store_id,
                   s.name AS store_name, s.address, s.city
            {STORE_PRICES}
            WHERE p.item_code = ANY(%(codes)s) AND {CHAIN_FILTER} AND {CITY_FILTER} AND {STORE_FILTER}
            ORDER BY p.item_code, x.agorot, c.name, x.store_id LIMIT %(limit)s""",
        {"codes": _codes(item_codes), "chain": chain, "city": city, "store_ids": store_ids,
         "limit": _limit(limit)},
    )


@mcp.tool(annotations=READ)
def compare_chains(item_codes: list[str], city: str | None = None) -> list[dict]:
    """Per item and chain: lowest, highest and average price and the number of
    stores, optionally only in one city."""
    return query(
        f"""SELECT p.item_code, min(p.item_name) AS item_name, c.chain_id, {CHAIN_NAME} AS chain_name,
                   min(x.agorot) / 100.0 AS min_price, max(x.agorot) / 100.0 AS max_price,
                   round(avg(x.agorot) / 100.0, 2) AS avg_price, count(*) AS stores,
                   max(p.seen_on) AS price_date
            {STORE_PRICES}
            WHERE p.item_code = ANY(%(codes)s) AND {CITY_FILTER}
            GROUP BY p.item_code, c.chain_id, {CHAIN_NAME}
            ORDER BY p.item_code, min(x.agorot)""",
        {"codes": _codes(item_codes), "city": city},
    )


# Not a tool any more (find_products / data_status cover it); kept for tests.
def get_store_prices(
    chain: str,
    store_id: int,
    query_text: str | None = None,
    limit: int = 200,
) -> list[dict]:
    """Products and prices of one store, optionally filtered by name words."""
    words = [w for w in (query_text or "").split() if w]
    return query(
        f"""SELECT p.item_code, p.item_name, p.manufacturer, p.quantity, p.unit_qty,
                   p.prices[array_position(p.store_ids, %(store)s)] / 100.0 AS price, p.seen_on
            FROM products p JOIN chains c USING (chain_id)
            WHERE {CHAIN_FILTER} AND %(store)s = ANY(p.store_ids)
              AND (SELECT coalesce(bool_and(p.item_name ILIKE '%%' || w || '%%'), true)
                   FROM unnest(%(words)s::text[]) AS w)
            ORDER BY p.item_name LIMIT %(limit)s""",
        {"chain": chain, "store": store_id, "words": words, "limit": _limit(limit)},
    )


@mcp.tool(annotations=READ)
def get_price_history(
    item_code: str,
    chain: str | None = None,
    store_ids: list[int] | None = None,
    days: int = 90,
) -> list[dict]:
    """Price changes of one item in the last `days` days: on changed_on the
    price in that store went from old_price to price. No row means the price
    did not change since collection began (see get_prices for today's price)."""
    return query(
        f"""SELECT h.changed_on, x.old_agorot / 100.0 AS old_price, x.agorot / 100.0 AS price,
                   c.chain_id, c.name AS chain_name, x.store_id, s.name AS store_name, s.city
            FROM price_changes h
            JOIN chains c USING (chain_id)
            CROSS JOIN LATERAL unnest(h.store_ids, h.prices, h.old_prices)
                AS x(store_id, agorot, old_agorot)
            LEFT JOIN stores s ON s.chain_id = h.chain_id AND s.store_id = x.store_id
            WHERE h.item_code = %(code)s AND {CHAIN_FILTER} AND {STORE_FILTER}
              AND h.changed_on >= current_date - %(days)s::int
            ORDER BY c.name, x.store_id, h.changed_on LIMIT 5000""",
        {"code": _codes([item_code])[0], "chain": chain, "store_ids": store_ids,
         "days": max(1, int(days))},
    )


NOW_IL = "(now() AT TIME ZONE 'Asia/Jerusalem')"


@mcp.tool(annotations=READ)
def get_promotions(
    item_codes: list[str] | None = None,
    query_text: str | None = None,
    chain: str | None = None,
    city: str | None = None,
    store_ids: list[int] | None = None,
    include_club_only: bool = True,
    include_coupons: bool = False,
    sort_by: str = "stores",
    min_percent_off: float | None = None,
    limit: int = 50,
) -> list[dict]:
    """Promotions running today. Filter by item codes, by words in the
    promotion text or product names (Hebrew), by chain, city or store ids.
    query_text works like find_products: prefix letters dropped, saved
    aliases included, "|" separates alternatives ("אקסל | משקה אנרגיה").

    discounted_price is the price for min_qty units (e.g. 2 for 12.00),
    discounted_unit_price is per unit. is_club_only means a club card is
    needed. With item_codes, regular_min_price/regular_max_price show the
    chain's usual shelf price of the first matching item, for comparison.

    regular_price is the usual shelf price of the promotion's first item at
    its stores (median) and percent_off how much cheaper one unit is with the
    promotion. To find the real big deals use sort_by="discount" (biggest
    percent_off first) and e.g. min_percent_off=30; sort_by="stores" (default)
    puts the promotions that run in the most stores first."""
    codes = _codes(item_codes or [])
    groups = _expand(query_text or "")
    params: dict = {}
    names_match = _match_sql(groups, ["item_name"], params, "n")
    text_match = _match_sql(groups, ["pr.description"], params, "d")
    order = ("pr.percent_off DESC NULLS LAST, cardinality(pr.store_ids) DESC"
             if sort_by == "discount" else "cardinality(pr.store_ids) DESC, pr.ends_at")
    return query(
        f"""WITH named AS (
                SELECT array_agg(DISTINCT item_code) AS codes FROM (
                    SELECT item_code FROM products
                    WHERE %(has_words)s AND {names_match}
                    LIMIT 500) x
            )
            SELECT pr.chain_id,
                   coalesce((%(sub_chains)s::text[])[1], (SELECT min(s.sub_chain) FROM unnest(pr.store_ids) sid
                             JOIN stores s ON s.chain_id = pr.chain_id AND s.store_id = sid
                             HAVING bool_and(coalesce(s.sub_chain = ANY(%(split_subs)s), false))),
                            c.name) AS chain_name,
                   -- a Shufersal promotion can run in יש חסד stores too
                   pr.promotion_id, pr.description,
                   pr.starts_at, pr.ends_at, pr.is_club_only, pr.club, pr.is_coupon,
                   pr.min_qty, pr.max_qty, pr.discounted_price,
                   -- the chains' own field is often per 100 g or per measure unit
                   CASE WHEN pr.discounted_price IS NOT NULL AND pr.min_qty >= 1
                        THEN round(pr.discounted_price / pr.min_qty, 2)
                        ELSE pr.discounted_unit_price END AS discounted_unit_price,
                   pr.discount_rate, pr.min_purchase_amount,
                   pr.regular_price, pr.percent_off,
                   CASE WHEN pr.percent_off IS NULL AND pr.regular_price IS NOT NULL THEN
                       'No percent: the promotion price is not a cheaper price of one unit of '
                       || 'the first item (a bundle with other products, a gift, or over 80%%); '
                       || 'read description.' END AS percent_off_note,
                   cardinality(pr.item_codes) AS items_count, pr.item_codes[1:30] AS item_codes,
                   -- stores of the chain asked for (יש חסד apart from שופרסל)
                   CASE WHEN %(sub_chains)s::text[] IS NULL AND NOT %(exclude_split)s
                        THEN cardinality(pr.store_ids)
                        ELSE (SELECT count(*) FROM unnest(pr.store_ids) sid
                              JOIN stores s ON s.chain_id = pr.chain_id AND s.store_id = sid
                              WHERE {CITY_FILTER.replace("%(city)s", "NULL")}) END AS stores_count,
                   CASE WHEN %(city)s::text IS NOT NULL THEN
                       (SELECT count(*) FROM unnest(pr.store_ids) sid
                        JOIN stores s ON s.chain_id = pr.chain_id AND s.store_id = sid
                        WHERE {CITY_FILTER}) END AS stores_in_city,
                   reg.min_price AS regular_min_price, reg.max_price AS regular_max_price,
                   reg.item_name
            FROM promotions pr
            JOIN chains c USING (chain_id)
            LEFT JOIN LATERAL (
                SELECT p.min_price, p.max_price, p.item_name FROM products p
                WHERE p.chain_id = pr.chain_id AND p.item_code = ANY(pr.item_codes)
                  AND p.item_code = ANY(%(codes)s)
                LIMIT 1) reg ON true
            WHERE {CHAIN_FILTER}
              AND (pr.starts_at IS NULL OR pr.starts_at <= {NOW_IL})
              AND (pr.ends_at IS NULL OR pr.ends_at >= {NOW_IL})
              AND (%(club)s OR NOT coalesce(pr.is_club_only, false))
              AND (%(coupons)s OR NOT coalesce(pr.is_coupon, false))
              AND (cardinality(%(codes)s::text[]) = 0 OR pr.item_codes && %(codes)s::text[])
              AND (NOT %(has_words)s OR {text_match}
                   OR pr.item_codes && coalesce((SELECT codes FROM named), '{{}}'))
              AND (%(store_ids)s::int[] IS NULL OR pr.store_ids && %(store_ids)s::int[])
              AND ((%(city)s::text IS NULL AND %(sub_chains)s::text[] IS NULL
                    AND NOT %(exclude_split)s) OR EXISTS (
                    SELECT 1 FROM unnest(pr.store_ids) sid
                    JOIN stores s ON s.chain_id = pr.chain_id AND s.store_id = sid
                    WHERE {CITY_FILTER}))
              AND (%(min_off)s::numeric IS NULL OR pr.percent_off >= %(min_off)s::numeric)
            ORDER BY {order}
            LIMIT %(limit)s""",
        params | {"min_off": min_percent_off, "codes": codes, "has_words": bool(groups), "chain": chain, "city": city, "store_ids": store_ids,
         "club": include_club_only, "coupons": include_coupons, "limit": _limit(limit)},
    )


@mcp.tool(annotations=READ)
def get_price_drops(
    days: int = 7,
    chain: str | None = None,
    city: str | None = None,
    min_percent: float = 10,
    limit: int = 100,
    include_suspicious: bool = False,
) -> list[dict]:
    """Shelf prices that went down in the last `days` days by at least
    `min_percent` percent, biggest drop first. One row per chain and item:
    the change made in most stores, with their number (stores); other_stores
    counts stores where the same item dropped from or to another price.
    Left out unless include_suspicious=True: new prices under 1 ILS, drops
    over 80% and short internal item codes ("פריט כללי", a six-pack at 1 ILS):
    they are nearly always data errors, not deals."""
    return query(
        f"""WITH drops AS (
                -- only each store's latest change of the item, so a price that
                -- went back and forth is listed once
                SELECT DISTINCT ON (h.chain_id, h.item_code, x.store_id)
                       h.changed_on, h.chain_id, h.item_code, x.store_id, x.agorot, x.old_agorot
                FROM price_changes h
                CROSS JOIN LATERAL unnest(h.store_ids, h.prices, h.old_prices)
                    AS x(store_id, agorot, old_agorot)
                WHERE h.changed_on >= current_date - %(days)s::int
                ORDER BY h.chain_id, h.item_code, x.store_id, h.changed_on DESC)
            , g AS (
            SELECT max(d.changed_on) AS changed_on, c.chain_id, {CHAIN_NAME} AS chain_name, d.item_code,
                   coalesce(nullif(p.item_name, ''), (SELECT q.item_name FROM products q
                                          WHERE q.item_code = d.item_code
                                            AND coalesce(q.item_name, '') <> '' LIMIT 1)) AS item_name,
                   p.manufacturer,
                   d.old_agorot / 100.0 AS old_price, d.agorot / 100.0 AS price,
                   round(100.0 * (d.old_agorot - d.agorot) / d.old_agorot, 1) AS drop_percent,
                   count(*) AS stores
            FROM drops d
            JOIN chains c USING (chain_id)
            LEFT JOIN products p ON p.chain_id = d.chain_id AND p.item_code = d.item_code
            LEFT JOIN stores s ON s.chain_id = d.chain_id AND s.store_id = d.store_id
            WHERE d.old_agorot > 0 AND d.agorot < d.old_agorot
              AND 100.0 * (d.old_agorot - d.agorot) / d.old_agorot >= %(min_percent)s
              AND (%(suspicious)s OR (d.agorot >= 100 AND length(d.item_code) >= 7
                   AND 100.0 * (d.old_agorot - d.agorot) / d.old_agorot <= 80))
              AND {CHAIN_FILTER} AND {CITY_FILTER}
            GROUP BY c.chain_id, {CHAIN_NAME}, d.item_code, p.item_name, p.manufacturer,
                     d.old_agorot, d.agorot)
            -- one row per chain and item: the change in most stores; stores
            -- with other old or new prices are counted in other_stores
            SELECT changed_on, chain_id, chain_name, item_code, item_name, manufacturer,
                   old_price, price, drop_percent, stores, other_stores
            FROM (SELECT DISTINCT ON (chain_name, item_code) g.*,
                         nullif(sum(stores) OVER (PARTITION BY chain_name, item_code) - stores, 0)
                             AS other_stores
                  FROM g ORDER BY chain_name, item_code, stores DESC, drop_percent DESC) t
            ORDER BY drop_percent DESC, stores DESC LIMIT %(limit)s""",
        {"days": max(1, int(days)), "chain": chain, "city": city,
         "min_percent": float(min_percent), "limit": _limit(limit),
         "suspicious": bool(include_suspicious)},
    )


def _watch_owner() -> str:
    """Keyless users may share an address (Claude and ChatGPT call from their
    own servers), so they get no watchlist."""
    user = current_user.get()
    if user == GUEST:
        raise ToolError("The watchlist needs a personal key. Connect with ?key=<your key> "
                              "(ask the server's owner for one).")
    return user


@mcp.tool(annotations=WRITE)
def add_to_watchlist(item_code: str, label: str | None = None) -> dict:
    """Add an item code to your watchlist (each API key has its own; not
    available without a key)."""
    owner = _watch_owner()
    code = _codes([item_code])[0]
    query(
        """INSERT INTO watchlist (owner, item_code, label) VALUES (%(owner)s, %(code)s, %(label)s)
           ON CONFLICT (owner, item_code)
           DO UPDATE SET label = COALESCE(EXCLUDED.label, watchlist.label)""",
        {"owner": owner, "code": code, "label": label},
        write=True,
    )
    return {"item_code": code, "label": label, "watching": True}


@mcp.tool(annotations=DELETE)
def remove_from_watchlist(item_code: str) -> dict:
    """Remove an item code from your watchlist."""
    code = _codes([item_code])[0]
    query(
        "DELETE FROM watchlist WHERE owner = %(owner)s AND item_code = %(code)s",
        {"owner": _watch_owner(), "code": code},
        write=True,
    )
    return {"item_code": code, "watching": False}


@mcp.tool(annotations=READ)
def get_watchlist(chain: str | None = None, city: str | None = None) -> list[dict]:
    """Watched items with today's lowest and highest price, where the lowest
    price is, and the date of the last price change."""
    return query(
        f"""WITH sp AS (
                SELECT p.item_code, p.item_name, x.agorot, {CHAIN_NAME} AS chain_name,
                       coalesce(s.name, x.store_id::text) AS store_name, s.city
                FROM watchlist wl
                JOIN products p ON p.item_code = wl.item_code AND wl.owner = %(owner)s
                JOIN chains c ON c.chain_id = p.chain_id
                CROSS JOIN LATERAL unnest(p.store_ids, p.prices) AS x(store_id, agorot)
                LEFT JOIN stores s ON s.chain_id = p.chain_id AND s.store_id = x.store_id
                WHERE {CHAIN_FILTER} AND {CITY_FILTER} AND x.agorot > 10 AND x.agorot * 10 >= {PRICE_MED}
            )
            SELECT w.item_code, w.label,
                   min(sp.item_name) AS item_name,
                   min(sp.agorot) / 100.0 AS min_price, max(sp.agorot) / 100.0 AS max_price,
                   count(sp.agorot) AS stores,
                   (array_agg(sp.chain_name || ' / ' || sp.store_name || coalesce(' (' || sp.city || ')', '')
                              ORDER BY sp.agorot))[1] AS cheapest_at,
                   (SELECT max(h.changed_on) FROM price_changes h
                    WHERE h.item_code = w.item_code) AS last_change
            FROM watchlist w LEFT JOIN sp ON sp.item_code = w.item_code
            WHERE w.owner = %(owner)s
            GROUP BY w.item_code, w.label, w.added_at ORDER BY w.added_at""",
        {"chain": chain, "city": city, "owner": _watch_owner()},
    )


# --------------------------------------------------------------------------- api keys


def _hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def _require_admin() -> None:
    if current_user.get() != ADMIN:
        raise ToolError("Only the owner's key (MCP_API_KEY) can manage API keys.")


@mcp.tool(annotations=WRITE)
def create_api_key(name: str, daily_limit: int = DEFAULT_DAILY_LIMIT) -> dict:
    """Owner only. Create an API key for another person, limited to
    `daily_limit` tool calls a day. The key is shown only once."""
    _require_admin()
    name = name.strip()
    if not name or name == ADMIN:
        raise ToolError("Choose another name.")
    key = "spm_" + secrets.token_urlsafe(24)
    query(
        """INSERT INTO api_keys (key_hash, name, daily_limit) VALUES (%(h)s, %(name)s, %(limit)s)""",
        {"h": _hash(key), "name": name, "limit": max(1, int(daily_limit))},
        write=True,
    )
    base = os.environ.get("RENDER_EXTERNAL_URL", "https://<your-service>.onrender.com")
    return {
        "name": name,
        "daily_limit": max(1, int(daily_limit)),
        "per_minute_limit": PER_MINUTE_LIMIT,
        "key": key,
        "connector_url": f"{base}/mcp?key={key}",
    }


@mcp.tool(annotations=READ)
def list_api_keys() -> list[dict]:
    """Owner only. API keys with their limit and calls today and in the last 7 days."""
    _require_admin()
    return query(
        """SELECT k.name, k.daily_limit, k.active, k.created_at,
                  coalesce(sum(u.calls) FILTER (WHERE u.day = current_date), 0) AS calls_today,
                  coalesce(sum(u.calls) FILTER (WHERE u.day > current_date - 7), 0) AS calls_7_days
           FROM api_keys k LEFT JOIN api_usage u USING (key_hash)
           GROUP BY k.key_hash ORDER BY k.created_at"""
    )


@mcp.tool(annotations=WRITE)
def update_api_key(name: str, daily_limit: int | None = None, active: bool | None = None) -> dict:
    """Owner only. Change a key's daily limit, or turn it off (active=false) or on."""
    _require_admin()
    rows = query(
        """UPDATE api_keys SET daily_limit = coalesce(%(limit)s, daily_limit),
                  active = coalesce(%(active)s, active)
           WHERE name = %(name)s RETURNING name, daily_limit, active""",
        {"name": name, "limit": daily_limit, "active": active},
        write=True,
    )
    if not rows:
        raise ToolError(f"No key named {name!r}.")
    return rows[0]


# --------------------------------------------------------------------------- http app


@mcp.custom_route("/health", methods=["GET"])
async def health(_: Request) -> JSONResponse:
    return JSONResponse({"ok": True})


def _count_tool_calls(body: bytes) -> int:
    try:
        payload = json.loads(body or b"null")
    except ValueError:
        return 0
    messages = payload if isinstance(payload, list) else [payload]
    return sum(1 for m in messages if isinstance(m, dict) and m.get("method") == "tools/call")


# Keyless callers. Claude, ChatGPT and other web apps call from their own
# servers, so many people can share one IP address: the per-address limits are
# generous, and a total for all keyless calls protects the database.
PUBLIC_DAILY_LIMIT = int(os.environ.get("PUBLIC_DAILY_LIMIT", "1000"))
PUBLIC_TOTAL_DAILY_LIMIT = int(os.environ.get("PUBLIC_TOTAL_DAILY_LIMIT", "10000"))
PUBLIC_PER_MINUTE_LIMIT = int(os.environ.get("PUBLIC_PER_MINUTE_LIMIT", "120"))
GUESTS_TOTAL = "guests-total"


def _charge_guest(ip_hash: str, calls: int) -> str | None:
    """Count the calls of a keyless caller, per IP address and in total.
    Returns an error."""
    if calls == 0:
        return None
    with connect() as conn:
        used = {}
        for key in (ip_hash, GUESTS_TOTAL):
            used[key] = conn.execute(
                """INSERT INTO api_usage (key_hash, day, calls) VALUES (%s, current_date, %s)
                   ON CONFLICT (key_hash, day) DO UPDATE SET calls = api_usage.calls + EXCLUDED.calls
                   RETURNING calls""",
                (key, calls),
            ).fetchone()[0]
        if used[ip_hash] > PUBLIC_DAILY_LIMIT or used[GUESTS_TOTAL] > PUBLIC_TOTAL_DAILY_LIMIT:
            conn.rollback()
            return ("the daily limit for use without a key was reached, try again tomorrow "
                    "or ask the server's owner for a personal key")
        conn.commit()
    return None


def _client_ip(request: Request) -> str:
    # Render (and most hosts) put the caller's address first in X-Forwarded-For.
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


def _charge(key_hash: str, calls: int) -> tuple[str | None, str | None]:
    """Look up a user key and count its calls. Returns (user name, error)."""
    with connect() as conn:
        row = conn.execute(
            "SELECT name, daily_limit, active FROM api_keys WHERE key_hash = %s", (key_hash,)
        ).fetchone()
        if row is None or not row[2]:
            return None, "unauthorized"
        name, daily_limit, _ = row
        if calls == 0:
            return name, None
        used = conn.execute(
            """INSERT INTO api_usage (key_hash, day, calls) VALUES (%s, current_date, %s)
               ON CONFLICT (key_hash, day) DO UPDATE SET calls = api_usage.calls + EXCLUDED.calls
               RETURNING calls""",
            (key_hash, calls),
        ).fetchone()[0]
        if used > daily_limit:
            conn.rollback()
            return name, f"daily limit of {daily_limit} tool calls reached, try again tomorrow"
        conn.commit()
    return name, None


class ApiKeyMiddleware:
    """Authenticate every request except /health.

    The key is accepted as "Authorization: Bearer <key>", "X-API-Key: <key>"
    or ?key=<key>.

    MCP_API_KEY is the owner's key: no limits, and the only key for the admin
    tools. Keys created with create_api_key are limited per day (tool calls)
    and per minute (requests). Without a key the server is open to anyone
    (PUBLIC_ACCESS, default on) as a guest: limits per IP address
    (PUBLIC_DAILY_LIMIT tool calls a day, PUBLIC_PER_MINUTE_LIMIT requests a
    minute) and in total (PUBLIC_TOTAL_DAILY_LIMIT), no watchlist and no
    admin tools. A wrong key is refused, so typos show.
    Without MCP_API_KEY set, the server is open with no limits (local
    development).
    """

    def __init__(self, app, api_key: str | None):
        self.app = app
        self.api_key = api_key
        self.recent: dict[str, deque] = defaultdict(deque)

    def _too_fast(self, key_hash: str, limit: int | None = None) -> bool:
        now = time.monotonic()
        window = self.recent[key_hash]
        while window and now - window[0] > 60:
            window.popleft()
        if len(window) >= (limit or PER_MINUTE_LIMIT):
            return True
        window.append(now)
        return False

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("path") == "/health":
            return await self.app(scope, receive, send)
        if not self.api_key:
            token = current_user.set(ADMIN)
            try:
                return await self.app(scope, receive, send)
            finally:
                current_user.reset(token)

        request = Request(scope, receive)
        # A "+" in ?key= arrives as a space when the URL was not encoded.
        supplied = request.query_params.get("key", "").replace(" ", "+")
        auth = request.headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            supplied = auth[7:].strip()
        elif request.headers.get("x-api-key"):
            supplied = request.headers["x-api-key"].strip()

        if supplied and hmac.compare_digest(supplied.encode(), self.api_key.encode()):
            user = ADMIN
        elif supplied:
            key_hash = _hash(supplied)
            if self._too_fast(key_hash):
                return await _error(scope, receive, send, 429, f"more than {PER_MINUTE_LIMIT} requests a minute")
            body = await request.body() if scope.get("method") == "POST" else b""
            user, error = await to_thread.run_sync(_charge, key_hash, _count_tool_calls(body))
            if error:
                status = 401 if user is None else 429
                return await _error(scope, receive, send, status, error)
            receive = _replay(body)
        elif PUBLIC_ACCESS:
            ip_hash = _hash("guest:" + _client_ip(request))
            user = GUEST
            if self._too_fast(ip_hash, PUBLIC_PER_MINUTE_LIMIT):
                return await _error(scope, receive, send, 429,
                                    f"more than {PUBLIC_PER_MINUTE_LIMIT} requests a minute")
            body = await request.body() if scope.get("method") == "POST" else b""
            error = await to_thread.run_sync(_charge_guest, ip_hash, _count_tool_calls(body))
            if error:
                return await _error(scope, receive, send, 429, error)
            receive = _replay(body)
        else:
            user = None
        if user is None:
            return await _error(scope, receive, send, 401, "unauthorized")

        token = current_user.set(user)
        try:
            return await self.app(scope, receive, send)
        finally:
            current_user.reset(token)


def _replay(body: bytes):
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    return receive


async def _error(scope, receive, send, status: int, message: str):
    headers = {"WWW-Authenticate": 'Bearer realm="super-price-mcp"'} if status == 401 else None
    response = JSONResponse({"error": message}, status_code=status, headers=headers)
    return await response(scope, receive, send)


def create_app():
    if os.environ.get("DATABASE_URL"):
        import threading

        def _init():
            try:
                with connect() as conn:
                    init_schema(conn)
            except Exception as exc:  # the server still runs; tools report DB errors
                print(f"schema init failed: {exc}")

        # In the background: the server must answer even while a long ingest
        # keeps the schema from being upgraded.
        threading.Thread(target=_init, daemon=True).start()
    app = mcp.streamable_http_app(stateless_http=True, json_response=True, host="0.0.0.0")
    return ApiKeyMiddleware(app, os.environ.get("MCP_API_KEY"))


app = create_app()


def main() -> None:
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))


if __name__ == "__main__":
    main()
