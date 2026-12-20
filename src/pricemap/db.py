"""Database schema and connection helpers (PostgreSQL)."""

from __future__ import annotations

import os

import psycopg

SCHEMA = """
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

-- Price changes: for each product and day, only the stores whose price changed
-- (or that started selling it). The first day of a product holds every store.
CREATE TABLE IF NOT EXISTS price_changes (
    chain_id    TEXT NOT NULL,
    item_code   TEXT NOT NULL,
    changed_on  DATE NOT NULL,
    store_ids   INTEGER[] NOT NULL,
    prices      INTEGER[] NOT NULL,
    PRIMARY KEY (chain_id, item_code, changed_on)
);
CREATE INDEX IF NOT EXISTS price_changes_item_idx ON price_changes (item_code, changed_on);

CREATE TABLE IF NOT EXISTS watchlist (
    item_code   TEXT PRIMARY KEY,
    label       TEXT,
    added_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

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


def init_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(SCHEMA)
    conn.commit()


if __name__ == "__main__":
    with connect() as c:
        init_schema(c)
    print("schema ready")
