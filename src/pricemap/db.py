"""Database schema and connection helpers (PostgreSQL)."""

from __future__ import annotations

import hashlib
import os
import time

import psycopg

SCHEMA = r"""
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS chains (
    chain_id    TEXT PRIMARY KEY,
    name        TEXT,
    scraper     TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stores (
    chain_id    TEXT NOT NULL,
    store_id    INTEGER NOT NULL,
    name        TEXT,
    sub_chain   TEXT,
    address     TEXT,
    city        TEXT,
    zip_code    TEXT,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chain_id, store_id)
);
CREATE INDEX IF NOT EXISTS stores_city_idx ON stores (city);

-- One row per product per chain. store_ids[i] sells the product at prices[i]
-- (agorot). Packing a chain's stores into arrays keeps every store's price while
-- the database stays small, because Postgres compresses the repeated values.
CREATE TABLE IF NOT EXISTS products (
    chain_id         TEXT NOT NULL,
    item_code        TEXT NOT NULL,
    item_name        TEXT,
    manufacturer     TEXT,
    quantity         NUMERIC,
    unit_qty         TEXT,
    unit_of_measure  TEXT,
    is_weighted      BOOLEAN,
    store_ids        INTEGER[] NOT NULL,
    prices           INTEGER[] NOT NULL,
    min_price        NUMERIC(10, 2) NOT NULL,
    max_price        NUMERIC(10, 2) NOT NULL,
    stores_count     INTEGER NOT NULL,
    seen_on          DATE NOT NULL,
    PRIMARY KEY (chain_id, item_code)
);
CREATE INDEX IF NOT EXISTS products_item_idx ON products (item_code);
CREATE INDEX IF NOT EXISTS products_name_trgm_idx ON products USING gin (item_name gin_trgm_ops);

-- Price changes: for each product and day, only the stores whose price changed,
-- with the old and the new price (agorot). A store's first price is not a change.
CREATE TABLE IF NOT EXISTS price_changes (
    chain_id    TEXT NOT NULL,
    item_code   TEXT NOT NULL,
    changed_on  DATE NOT NULL,
    store_ids   INTEGER[] NOT NULL,
    prices      INTEGER[] NOT NULL,
    old_prices  INTEGER[],
    PRIMARY KEY (chain_id, item_code, changed_on)
);
-- Upgrade: the first version also saved every first price, which doubled the size.
-- Migrations run only when needed: ALTER TABLE takes a lock that waits for
-- (and then blocks) every running ingest, even when the column exists.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_name = 'price_changes' AND column_name = 'old_prices') THEN
        ALTER TABLE price_changes ADD COLUMN old_prices INTEGER[];
        DELETE FROM price_changes WHERE old_prices IS NULL;
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS price_changes_item_idx ON price_changes (item_code, changed_on);

-- Promotions per chain. One row per promotion, with the stores that run it.
CREATE TABLE IF NOT EXISTS promotions (
    chain_id               TEXT NOT NULL,
    promotion_id           TEXT NOT NULL,
    description            TEXT,
    starts_at              TIMESTAMP,
    ends_at                TIMESTAMP,
    club                   TEXT,
    is_club_only           BOOLEAN,
    is_coupon              BOOLEAN,
    reward_type            TEXT,
    min_qty                NUMERIC,
    max_qty                NUMERIC,
    discounted_price       NUMERIC(10, 2),
    discounted_unit_price  NUMERIC(12, 4),
    discount_rate          NUMERIC,
    min_purchase_amount    NUMERIC(10, 2),
    item_codes             TEXT[] NOT NULL,
    store_ids              INTEGER[] NOT NULL,
    seen_on                DATE NOT NULL,
    PRIMARY KEY (chain_id, promotion_id)
);
CREATE INDEX IF NOT EXISTS promotions_items_idx ON promotions USING gin (item_codes);
-- Usual shelf price of the promotion's first item at its stores, and how much
-- cheaper the promotion makes one unit (filled by the ingest).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_name = 'promotions' AND column_name = 'percent_off') THEN
        ALTER TABLE promotions ADD COLUMN IF NOT EXISTS regular_price NUMERIC(10, 2);
        ALTER TABLE promotions ADD COLUMN IF NOT EXISTS percent_off NUMERIC(5, 1);
    END IF;
END $$;

-- Each API key has its own watchlist; the admin key (MCP_API_KEY) is 'admin'.
CREATE TABLE IF NOT EXISTS watchlist (
    owner       TEXT NOT NULL DEFAULT 'admin',
    item_code   TEXT NOT NULL,
    label       TEXT,
    added_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (owner, item_code)
);
-- Upgrade the first version, where the watchlist had no owner.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_name = 'watchlist' AND column_name = 'owner') THEN
        ALTER TABLE watchlist ADD COLUMN owner TEXT NOT NULL DEFAULT 'admin';
        ALTER TABLE watchlist DROP CONSTRAINT watchlist_pkey;
        ALTER TABLE watchlist ADD PRIMARY KEY (owner, item_code);
    END IF;
END $$;

-- Keys for other users. Only the sha256 of a key is stored.
CREATE TABLE IF NOT EXISTS api_keys (
    key_hash     TEXT PRIMARY KEY,
    name         TEXT NOT NULL UNIQUE,
    daily_limit  INTEGER NOT NULL,
    active       BOOLEAN NOT NULL DEFAULT true,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS api_usage (
    key_hash  TEXT NOT NULL,
    day       DATE NOT NULL,
    calls     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (key_hash, day)
);

-- Other names of a word for product search (brands, English, spelling), e.g.
-- "אקסל" <-> "XL". find_products also looks for the aliases of each word.
CREATE TABLE IF NOT EXISTS search_aliases (
    term      TEXT NOT NULL,
    alias     TEXT NOT NULL,
    added_by  TEXT NOT NULL DEFAULT 'seed',
    added_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (term, alias)
);
INSERT INTO search_aliases (term, alias)
SELECT lower(t), a FROM (VALUES
    ('אקסל', 'XL'), ('xl', 'אקסל'),
    ('רדבול', 'רד בול'), ('רדבול', 'RED BULL'),
    ('נסקפה', 'נס קפה'), ('נסקפה', 'NESCAFE'),
    ('קוקה', 'COCA'), ('קולה', 'COLA'),
    ('פפסי', 'PEPSI'), ('pepsi', 'פפסי'),
    ('קורנפלקס', 'קורן פלקס'), ('קורנפלקס', 'CORN FLAKES'),
    ('נוטלה', 'NUTELLA'), ('פרינגלס', 'PRINGLES'), ('אוראו', 'OREO'),
    ('קיטקט', 'KIT KAT'), ('קיטקט', 'קיט קט'), ('ליפטון', 'LIPTON'),
    ('שמפו', 'SHAMPOO'), ('טישו', 'TISSUE'), ('יוגורט', 'יגורט'), ('פסטה', 'PASTA'), ('ספגטי', 'SPAGHETTI'),
    ('קטשופ', 'KETCHUP'), ('מיונז', 'MAYO'),
    ('טונה', 'TUNA'), ('דיאט', 'DIET'), ('זירו', 'ZERO')
) AS v(t, a)
WHERE NOT EXISTS (SELECT 1 FROM search_aliases)  -- seed once only
ON CONFLICT DO NOTHING;

-- Package size in ml or grams, from the name ("1 ליטר", "500ג") or the
-- quantity and unit fields; NULL when unknown.
CREATE OR REPLACE FUNCTION item_size(name text, qty numeric, unit text) RETURNS numeric
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $f$
SELECT CASE WHEN s > 0 AND s < 100000 THEN round(s, 1) END FROM (SELECT CASE
    -- sold by length (toilet paper, foil): no weight or volume; paper goods
    -- are sold by rolls or sheets, their "ג" or grams field is a count
    WHEN unit IN ('מטרים', 'מטר') OR name ~ '(נייר|מגבות|ממחטות|טישו)' THEN NULL ELSE COALESCE(
    -- "100*10ג" is 10 units of 100 g (the unit word follows the count): one
    -- unit is the larger number; "4*140 גרם" stays 140 below
    (SELECT m[1]::numeric FROM regexp_match(name,
        '(?:^|[^0-9.])(\d{2,3})\s*[*xX]\s*(\d{1,2})\s*(גרם|גר|ג''|ג|מ"ל|מל)(?![א-ת])') AS m
     WHERE m[1]::numeric > m[2]::numeric),
    (SELECT CASE
            -- paper goods: "30 ג" is 30 rolls (גלילים), not grams
            WHEN m[2] IN ('ג', 'ג''') AND name ~ '(נייר|מגבות|ממחטות|טישו)' THEN NULL
            WHEN m[2] IN ('ליטר', 'ליטרים', 'ל', 'ל''', 'קילוגרם', 'קילוגרמים', 'קילו',
                               'ק"ג', 'ק''ג', 'ק''''ג', 'קג')
                 THEN m[1]::numeric * 1000 ELSE m[1]::numeric END
     FROM regexp_match(name,
        '(\d+(?:\.\d+)?)\s*(מיליליטרים|מיליליטר|ליטרים|ליטר|קילוגרמים|קילוגרם|קילו|גרמים|גרם|מ"ל|מ''''ל|מ''ל|מל''|מל|ק"ג|ק''''ג|ק''ג|קג|גר|ל''|ג''|ל|ג)(?![א-ת])') AS m),
    CASE WHEN unit IN ('מיליליטר', 'מיליליטרים', 'מ''ל', 'מ''''ל', 'מל''', 'מ"ל', 'מל', 'סמ"ק',
                       'גרם', 'גרמים', 'ג"ר') THEN qty
         WHEN unit IN ('ליטר', 'ליטרים', 'קילוגרם', 'קילוגרמים', 'ק"ג', 'ק''''ג', 'קילו', 'קג', 'KG')
              THEN qty * 1000
    END) END AS s) x
$f$;

-- The size most chains give a barcode (-1 = most give none). Jars and cans:
-- some chains publish the drained weight, others the net weight; when a
-- size 1.25 to 2 times the common one is given by 2+ chains, it wins,
-- so price per kg compares the same kind of weight.
CREATE OR REPLACE FUNCTION barcode_size(code text) RETURNS numeric
LANGUAGE sql STABLE PARALLEL SAFE AS $f$
WITH z AS (SELECT coalesce(item_size(q.item_name, q.quantity, q.unit_qty), -1) AS sz
           FROM products q WHERE q.item_code = code),
     g AS (SELECT sz, count(*) AS n FROM z GROUP BY sz),
     m AS (SELECT sz FROM g ORDER BY n DESC, sz LIMIT 1)
SELECT coalesce((SELECT max(g.sz) FROM g, m
                 WHERE m.sz > 0 AND g.n >= 2 AND g.sz >= 1.25 * m.sz AND m.sz >= 0.5 * g.sz),
                (SELECT sz FROM m))
$f$;

CREATE TABLE IF NOT EXISTS ingest_runs (
    id            BIGSERIAL PRIMARY KEY,
    chain         TEXT NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT NOT NULL DEFAULT 'running',
    stores_count  INTEGER,
    prices_count  INTEGER,
    changes_count INTEGER,
    error         TEXT
);
"""


def database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL is not set")
    return url


def connect(**kwargs) -> psycopg.Connection:
    return psycopg.connect(database_url(), **kwargs)


def schema_version() -> str:
    return hashlib.sha1(SCHEMA.encode()).hexdigest()[:16]


def init_schema(conn: psycopg.Connection, tries: int = 20, wait: float = 30) -> bool:
    """Create or upgrade the schema, only when SCHEMA changed.

    Even "CREATE INDEX IF NOT EXISTS" locks its table, so running SCHEMA while
    an ingest holds a long transaction on products made it wait, and every
    later query on those tables (the MCP server's too) queued behind it. So:
    skip when the stored version matches, and never wait more than a few
    seconds for a lock; try again later instead. Returns False if it gave up.
    """
    version = schema_version()
    for attempt in range(tries):
        try:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout = '5s'")
                # Parallel ingest jobs start together; one at a time.
                cur.execute("SELECT pg_advisory_xact_lock(727274)")
                cur.execute("CREATE TABLE IF NOT EXISTS schema_version "
                            "(id INTEGER PRIMARY KEY, version TEXT NOT NULL)")
                cur.execute("SELECT version FROM schema_version WHERE id = 1")
                row = cur.fetchone()
                if row is None or row[0] != version:
                    cur.execute(SCHEMA)
                    cur.execute("INSERT INTO schema_version VALUES (1, %s) ON CONFLICT (id) "
                                "DO UPDATE SET version = EXCLUDED.version", (version,))
            conn.commit()
            return True
        except psycopg.errors.LockNotAvailable:
            conn.rollback()
            print(f"schema busy (a long ingest transaction), retry {attempt + 1}/{tries}")
            if attempt + 1 < tries:
                time.sleep(wait)
    return False

if __name__ == "__main__":
    with connect() as c:
        init_schema(c)
    print("schema ready")
