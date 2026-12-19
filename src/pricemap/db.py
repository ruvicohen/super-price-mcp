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
    tracked     BOOLEAN NOT NULL DEFAULT false,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (chain_id, store_id)
);
CREATE INDEX IF NOT EXISTS stores_city_idx ON stores (city);

-- Latest known price of each item in each tracked store.
CREATE TABLE IF NOT EXISTS prices (
    chain_id          TEXT NOT NULL,
    store_id          INTEGER NOT NULL,
    item_code         TEXT NOT NULL,
    item_name         TEXT,
    manufacturer      TEXT,
    quantity          NUMERIC,
    unit_qty          TEXT,
    unit_of_measure   TEXT,
    is_weighted       BOOLEAN,
    price             NUMERIC(10, 2) NOT NULL,
    unit_price        NUMERIC(12, 4),
    price_updated_at  TIMESTAMP,
    seen_on           DATE NOT NULL,
    PRIMARY KEY (chain_id, store_id, item_code)
);
CREATE INDEX IF NOT EXISTS prices_item_idx ON prices (item_code);
CREATE INDEX IF NOT EXISTS prices_name_trgm_idx ON prices USING gin (item_name gin_trgm_ops);

-- One row per price change (not per day), so history stays small.
CREATE TABLE IF NOT EXISTS price_history (
    chain_id    TEXT NOT NULL,
    store_id    INTEGER NOT NULL,
    item_code   TEXT NOT NULL,
    valid_from  DATE NOT NULL,
    price       NUMERIC(10, 2) NOT NULL,
    unit_price  NUMERIC(12, 4),
    PRIMARY KEY (chain_id, store_id, item_code, valid_from)
);
CREATE INDEX IF NOT EXISTS price_history_item_idx ON price_history (item_code, valid_from);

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
