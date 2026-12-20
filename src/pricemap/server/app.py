"""MCP server exposing Israeli supermarket prices from the database.

The server only returns data (prices, stores, history). Comparing baskets,
alerting and deciding is left to the agent that calls it.
"""

from __future__ import annotations

import hmac
import os
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import psycopg
from psycopg.rows import dict_row
from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import JSONResponse

from pricemap.db import database_url

INSTRUCTIONS = """\
Supermarket prices in Israel, from the files that chains must publish under the
price transparency law, refreshed once a day. Prices are shelf prices in ILS
without promotions. item_code is usually the product barcode. Use
search_products to find item codes, then get_prices (every store),
compare_chains (per chain) or get_price_history. Every store of every chain is
covered. Store ids are per chain. Product and store names are in Hebrew, so
search in Hebrew."""

mcp = MCPServer(name="super-price-map", instructions=INSTRUCTIONS, version="0.1.0")

MAX_LIMIT = 500


# --------------------------------------------------------------------------- helpers


def _clean(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def query(sql: str, params: dict | None = None, write: bool = False) -> list[dict]:
    with psycopg.connect(database_url(), row_factory=dict_row, connect_timeout=15) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or {})
            rows = cur.fetchall() if cur.description else []
        if write:
            conn.commit()
    return [{k: _clean(v) for k, v in row.items()} for row in rows]


def _limit(limit: int) -> int:
    return max(1, min(int(limit), MAX_LIMIT))


CHAIN_FILTER = """(%(chain)s::text IS NULL OR c.chain_id = %(chain)s OR c.scraper ILIKE %(chain)s
                   OR c.name ILIKE '%%' || %(chain)s || '%%')"""
CITY_FILTER = "(%(city)s::text IS NULL OR s.city ILIKE '%%' || %(city)s || '%%')"
STORE_FILTER = "(%(store_ids)s::int[] IS NULL OR x.store_id = ANY(%(store_ids)s))"

# Every store price of the matching products, one row per product and store.
STORE_PRICES = """
    FROM products p
    JOIN chains c USING (chain_id)
    CROSS JOIN LATERAL unnest(p.store_ids, p.prices) AS x(store_id, agorot)
    LEFT JOIN stores s ON s.chain_id = p.chain_id AND s.store_id = x.store_id
"""


def _codes(item_codes: list[str]) -> list[str]:
    return [c.strip().lstrip("0") or c.strip() for c in item_codes if c and c.strip()]


# --------------------------------------------------------------------------- tools


@mcp.tool()
def data_status() -> dict:
    """When the data was last refreshed, per chain, and how much is stored."""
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
    return {"totals": totals, "last_runs": runs}


@mcp.tool()
def list_chains() -> list[dict]:
    """Chains in the database, with their number of stores and products."""
    return query(
        """SELECT c.chain_id, c.name, c.scraper,
                  (SELECT count(*) FROM stores s WHERE s.chain_id = c.chain_id) AS stores,
                  (SELECT count(*) FROM products p WHERE p.chain_id = c.chain_id) AS products,
                  (SELECT max(seen_on) FROM products p WHERE p.chain_id = c.chain_id) AS prices_date
           FROM chains c ORDER BY c.name"""
    )


@mcp.tool()
def find_stores(
    city: str | None = None,
    chain: str | None = None,
    name: str | None = None,
    limit: int = 50,
) -> list[dict]:
    """Find stores by city, chain (id, name or scraper name such as SHUFERSAL)
    or store name."""
    return query(
        f"""SELECT c.chain_id, c.name AS chain_name, s.store_id, s.name, s.sub_chain,
                   s.address, s.city
            FROM stores s JOIN chains c USING (chain_id)
            WHERE {CHAIN_FILTER} AND {CITY_FILTER}
              AND (%(name)s::text IS NULL OR s.name ILIKE '%%' || %(name)s || '%%')
            ORDER BY c.name, s.city, s.store_id LIMIT %(limit)s""",
        {"chain": chain, "city": city, "name": name, "limit": _limit(limit)},
    )


@mcp.tool()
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


@mcp.tool()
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
                   p.unit_of_measure, p.is_weighted, x.agorot / 100.0 AS price, p.seen_on,
                   c.chain_id, c.name AS chain_name, x.store_id, s.name AS store_name,
                   s.address, s.city
            {STORE_PRICES}
            WHERE p.item_code = ANY(%(codes)s) AND {CHAIN_FILTER} AND {CITY_FILTER} AND {STORE_FILTER}
            ORDER BY p.item_code, x.agorot, c.name, x.store_id LIMIT %(limit)s""",
        {"codes": _codes(item_codes), "chain": chain, "city": city, "store_ids": store_ids,
         "limit": _limit(limit)},
    )


@mcp.tool()
def compare_chains(item_codes: list[str], city: str | None = None) -> list[dict]:
    """Per item and chain: lowest, highest and average price and the number of
    stores, optionally only in one city."""
    return query(
        f"""SELECT p.item_code, min(p.item_name) AS item_name, c.chain_id, c.name AS chain_name,
                   min(x.agorot) / 100.0 AS min_price, max(x.agorot) / 100.0 AS max_price,
                   round(avg(x.agorot) / 100.0, 2) AS avg_price, count(*) AS stores
            {STORE_PRICES}
            WHERE p.item_code = ANY(%(codes)s) AND {CITY_FILTER}
            GROUP BY p.item_code, c.chain_id, c.name
            ORDER BY p.item_code, min(x.agorot)""",
        {"codes": _codes(item_codes), "city": city},
    )


@mcp.tool()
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


@mcp.tool()
def get_price_history(
    item_code: str,
    chain: str | None = None,
    store_ids: list[int] | None = None,
    days: int = 90,
) -> list[dict]:
    """Price changes of one item in the last `days` days. Each row is a price
    that started on changed_on in that store and held until its next row. The
    first row of a store is the price when collection began."""
    return query(
        f"""SELECT h.changed_on, x.agorot / 100.0 AS price,
                   c.chain_id, c.name AS chain_name, x.store_id, s.name AS store_name, s.city
            FROM price_changes h
            JOIN chains c USING (chain_id)
            CROSS JOIN LATERAL unnest(h.store_ids, h.prices) AS x(store_id, agorot)
            LEFT JOIN stores s ON s.chain_id = h.chain_id AND s.store_id = x.store_id
            WHERE h.item_code = %(code)s AND {CHAIN_FILTER} AND {STORE_FILTER}
              AND h.changed_on >= current_date - %(days)s::int
            ORDER BY c.name, x.store_id, h.changed_on LIMIT 5000""",
        {"code": _codes([item_code])[0], "chain": chain, "store_ids": store_ids,
         "days": max(1, int(days))},
    )


@mcp.tool()
def add_to_watchlist(item_code: str, label: str | None = None) -> dict:
    """Add an item code to the personal watchlist."""
    code = _codes([item_code])[0]
    query(
        """INSERT INTO watchlist (item_code, label) VALUES (%(code)s, %(label)s)
           ON CONFLICT (item_code) DO UPDATE SET label = COALESCE(EXCLUDED.label, watchlist.label)""",
        {"code": code, "label": label},
        write=True,
    )
    return {"item_code": code, "label": label, "watching": True}


@mcp.tool()
def remove_from_watchlist(item_code: str) -> dict:
    """Remove an item code from the watchlist."""
    code = _codes([item_code])[0]
    query("DELETE FROM watchlist WHERE item_code = %(code)s", {"code": code}, write=True)
    return {"item_code": code, "watching": False}


@mcp.tool()
def get_watchlist(chain: str | None = None, city: str | None = None) -> list[dict]:
    """Watched items with today's lowest and highest price, where the lowest
    price is, and the date of the last price change."""
    return query(
        f"""WITH sp AS (
                SELECT p.item_code, p.item_name, x.agorot, c.name AS chain_name,
                       coalesce(s.name, x.store_id::text) AS store_name, s.city
                FROM watchlist wl
                JOIN products p ON p.item_code = wl.item_code
                JOIN chains c ON c.chain_id = p.chain_id
                CROSS JOIN LATERAL unnest(p.store_ids, p.prices) AS x(store_id, agorot)
                LEFT JOIN stores s ON s.chain_id = p.chain_id AND s.store_id = x.store_id
                WHERE {CHAIN_FILTER} AND {CITY_FILTER}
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
            GROUP BY w.item_code, w.label, w.added_at ORDER BY w.added_at""",
        {"chain": chain, "city": city},
    )


# --------------------------------------------------------------------------- http app


@mcp.custom_route("/health", methods=["GET"])
async def health(_: Request) -> JSONResponse:
    return JSONResponse({"ok": True})


class ApiKeyMiddleware:
    """Require MCP_API_KEY as a Bearer token or as ?key=... (when it is set)."""

    def __init__(self, app, api_key: str | None):
        self.app = app
        self.api_key = api_key

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not self.api_key or scope.get("path") == "/health":
            return await self.app(scope, receive, send)
        request = Request(scope)
        supplied = request.query_params.get("key", "")
        auth = request.headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            supplied = auth[7:].strip()
        if not hmac.compare_digest(supplied.encode(), self.api_key.encode()):
            response = JSONResponse({"error": "unauthorized"}, status_code=401)
            return await response(scope, receive, send)
        return await self.app(scope, receive, send)


def create_app():
    app = mcp.streamable_http_app(stateless_http=True, json_response=True, host="0.0.0.0")
    return ApiKeyMiddleware(app, os.environ.get("MCP_API_KEY"))


app = create_app()


def main() -> None:
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))


if __name__ == "__main__":
    main()
