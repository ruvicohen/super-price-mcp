"""Daily ingest: download price-transparency files and load them into Postgres.

Every store's full price list (PriceFull) of every chain is parsed, then each
product is saved once per chain with the price in every store packed into
arrays (see the products table in pricemap.db).

Usage:
    python -m pricemap.ingest.run                      # chains in config/tracked.yaml
    python -m pricemap.ingest.run --chain SHUFERSAL
    python -m pricemap.ingest.run --chain SHUFERSAL --from-dir dumps/Shufersal --dry-run
    python -m pricemap.ingest.run --list-chains
"""

from __future__ import annotations

import argparse
import os
import array
import csv
import logging
import re
import shutil
import sys
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from pricemap.ingest.parse import (
    PriceRow,
    parse_promo_file,
    file_kind,
    file_timestamp,
    iter_files,
    parse_price_file,
    parse_stores_file,
)

log = logging.getLogger("pricemap.ingest")
TZ = ZoneInfo("Asia/Jerusalem")
DEFAULT_CONFIG = Path("config") / "tracked.yaml"  # relative to the repo root
# A store missing from today's files keeps its last prices this long.
CARRY_OVER_DAYS = 7


# --------------------------------------------------------------------------- config


def active_scrapers() -> list[str]:
    from il_supermarket_scarper import ScraperFactory

    return [getattr(s, "name", str(s)) for s in ScraperFactory.all_active()]


def load_config(path: Path) -> list[str]:
    """Return the scraper names to run."""
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    chains = data.get("chains", "all")
    exclude = {c.strip().upper() for c in data.get("exclude") or []}
    if isinstance(chains, str):
        if chains.strip().lower() != "all":
            raise ValueError(f"chains must be a list or 'all', got {chains!r}")
        names = active_scrapers()
    else:
        names = [(c["scraper"] if isinstance(c, dict) else c).strip().upper() for c in chains]
    return [n for n in names if n not in exclude]


# --------------------------------------------------------------------------- download


def download(scraper: str, target: Path, day: date, stores_only_days: int = 0) -> Path:
    """Download the chain's Stores, PriceFull and PromoFull files of ``day`` into ``target``.

    Chain sites list months of old files, so only the given day's files are taken.
    With ``stores_only_days`` only Stores files are taken, of that many days up
    to ``day`` (some chains publish their store list only now and then).
    """
    from il_supermarket_scarper import FileTypesFilters, ScarpingTask
    from il_supermarket_scarper.utils import DumpFolderNames

    if stores_only_days:
        types = [FileTypesFilters.STORE_FILE.name]
        days = "|".join(f"{day - timedelta(days=i):%Y%m%d}" for i in range(stores_only_days))
        regex = rf"-({days})"
    else:
        types = [
            FileTypesFilters.STORE_FILE.name,
            FileTypesFilters.PRICE_FULL_FILE.name,
            FileTypesFilters.PROMO_FULL_FILE.name,
        ]
        regex = rf"-{day:%Y%m%d}"
    task = ScarpingTask(
        enabled_scrapers=[scraper],
        files_types=types,
        file_name_regex=regex,
        multiprocessing=1,
        output_configuration={"output_mode": "disk", "base_storage_path": str(target)},
        status_configuration={"database_type": "json", "base_path": str(target / "status")},
    )
    task.start(single_pass=True)
    task.join()
    return target / DumpFolderNames[scraper].value


# --------------------------------------------------------------------------- selection


def store_id_from_name(name: str) -> int | None:
    # PriceFull<chain>-<store>-<timestamp> or PriceFull<chain>-<sub>-<store>-<date>-<time>
    match = re.search(r"-(\d+)-20\d{6}", name)
    return int(match.group(1)) if match else None


def pick_latest(folder: Path, kind_wanted: str = "pricefull"):
    """Return (latest stores file, {store_id: latest file of ``kind_wanted``})."""
    stores_files = []
    by_store: dict[int, tuple[str, Path]] = {}
    for path in iter_files(folder):
        kind = file_kind(path.name)
        if kind == "stores":
            stores_files.append((file_timestamp(path.name), path))
        elif kind == kind_wanted:
            store_id = store_id_from_name(path.name)
            if store_id is None:
                continue
            stamp = file_timestamp(path.name)
            if store_id not in by_store or stamp > by_store[store_id][0]:
                by_store[store_id] = (stamp, path)
    latest_stores = max(stores_files)[1] if stores_files else None
    return latest_stores, {sid: p for sid, (_, p) in by_store.items()}


# --------------------------------------------------------------------------- cities

_CITIES: dict[int, str] | None = None


NO_CITY = {"", "לא רשום", "unknown", "לא ידוע"}
CITY_ABBREVIATIONS = {
    'ת"א': "תל אביב - יפו", 'פ"ת': "פתח תקווה", 'ב"ש': "באר שבע", 'ראשל"צ': "ראשון לציון",
    'ראש"לצ': "ראשון לציון", 'כ"ס': "כפר סבא", "ק.גת": "קרית גת", 'ר"ג': "רמת גן",
    'ק"ש': "קרית שמונה", 'נס"צ': "נס ציונה", 'ק"א': "קרית אתא", 'ק"ג': "קרית גת",
}
_CITY_NAMES: list[tuple[str, str]] | None = None


def store_city(city: str | None, name: str | None, address: str | None) -> str | None:
    """The store's city; when the file gives none, a known city named in the
    store's name ("משנת יוסף חריש" -> "חריש"). Addresses are not used: their
    street names are often place names ("ספיר 1")."""
    city = city_name(city)
    if city and city.strip() not in NO_CITY:
        return city
    global _CITY_NAMES
    if _CITY_NAMES is None:
        city_name("0")  # loads the list
        # Also the short form people write: "תל אביב" for "תל אביב - יפו",
        # "מודיעין" for "מודיעין-מכבים-רעות".
        forms: dict[str, str] = {}
        for full in (_CITIES or {}).values():
            if full in NO_CITY:
                continue
            for form in (full, full.split(" - ")[0], full.split("-")[0]):
                form = form.replace("-", " ").strip()
                if len(form) >= 3:
                    forms.setdefault(form, full)
        for short, full in CITY_ABBREVIATIONS.items():
            forms[short] = full
        _CITY_NAMES = sorted(forms.items(), key=lambda kv: len(kv[0]), reverse=True)
    text = " " + re.sub(r"[-,()\[\]/]", " ", name or "") + " "
    # The city usually ends the name ("..., שד' לכיש 181 ק.גת"): take the
    # match that ends last, the longest one on a tie.
    best = None
    for form, full in _CITY_NAMES:
        at = text.rfind(f" {form} ")
        if at >= 0:
            key = (at + len(form), len(form))
            if best is None or key > best[0]:
                best = (key, full)
    return best[1] if best else city


def city_name(value: str | None) -> str | None:
    """Some chains publish the CBS locality code instead of the city name."""
    global _CITIES
    if value is None or not value.strip().isdigit():
        return value
    if _CITIES is None:
        path = Path(__file__).with_name("cities.csv")
        with path.open(encoding="utf-8") as f:
            _CITIES = {int(r["code"]): r["name"] for r in csv.DictReader(f)}
    return _CITIES.get(int(value), value)


# --------------------------------------------------------------------------- packing


@dataclass
class Packed:
    """One product of one chain: its details and its price in each store."""

    info: PriceRow
    stores: array.array = field(default_factory=lambda: array.array("i"))
    prices: array.array = field(default_factory=lambda: array.array("i"))


MIN_REAL_PRICE = Decimal("0.10")


def agorot(price: Decimal) -> int:
    return int((price * 100).to_integral_value())


def _parse_or_skip(parse, path: Path):
    """Parse one file; a broken or cut-off file (it happens) is skipped with a
    warning instead of failing the whole chain."""
    try:
        return parse(path)
    except Exception as exc:  # noqa: BLE001 - XMLSyntaxError, bad encoding...
        log.warning("skipping broken file %s: %s: %s", path.name, type(exc).__name__, exc)
        return None


def pack_chain(price_files: dict[int, Path]) -> tuple[str | None, dict[str, Packed], set[int]]:
    """Parse every store file of a chain into packed products."""
    chain_id = None
    products: dict[str, Packed] = {}
    stores_seen: set[int] = set()
    for name_store_id, path in sorted(price_files.items()):
        parsed = _parse_or_skip(parse_price_file, path)
        if parsed is None:
            continue  # like no file today: the store keeps its previous prices
        store_id = parsed.store_id or name_store_id
        if store_id in stores_seen:
            continue
        chain_id = chain_id or parsed.chain_id
        if not parsed.items:
            # An empty file is a publishing glitch, not a store that sells
            # nothing: keep the store's previous prices (as with no file).
            log.warning("store %s: price file %s has no items", store_id, path.name)
            continue
        stores_seen.add(store_id)
        seen_here: set[str] = set()
        for row in parsed.items:
            if row.item_code in seen_here:  # a file can list an item twice
                continue
            # 0.10 or less is a placeholder for "no price", not a real price
            if row.price is None or row.price <= MIN_REAL_PRICE:
                continue
            seen_here.add(row.item_code)
            entry = products.get(row.item_code)
            if entry is None:
                entry = products[row.item_code] = Packed(info=row)
            elif row.item_name and not entry.info.item_name:
                entry.info = row
            entry.stores.append(store_id)
            entry.prices.append(agorot(row.price))
    return chain_id, products, stores_seen


def merge(
    today: dict[int, int], previous: dict[int, int] | None, carry_stores: set[int]
) -> tuple[dict[int, int], dict[int, int]]:
    """Merge today's {store: price} with the previous one.

    Stores that had no file today keep their previous price when they are in
    ``carry_stores``. Returns (merged, changed) where changed maps each store
    whose price changed to (old price, new price).
    """
    merged = dict(today)
    previous = previous or {}
    for store, price in previous.items():
        if store not in merged and store in carry_stores:
            merged[store] = price
    changed = {s: (previous[s], p) for s, p in today.items() if s in previous and previous[s] != p}
    return merged, changed


def _price(agorot_value: int) -> Decimal:
    return Decimal(agorot_value) / 100


# --------------------------------------------------------------------------- load


SEED_STORES = Path(__file__).with_name("seed_stores")
# Cities checked by hand where a chain's file is wrong ("אור עקיבא" filed as
# חיפה): chain_id,store_id,city,why. They win over every file.
CITY_FIXES = Path(__file__).with_name("store_city_fixes.csv")
_FIXES: dict | None = None


def fixed_city(chain_id: str, store_id: int, city: str | None) -> str | None:
    global _FIXES
    if _FIXES is None:
        _FIXES = {}
        if CITY_FIXES.exists():
            with CITY_FIXES.open(encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    _FIXES[(r["chain_id"], int(r["store_id"]))] = r["city"]
    return _FIXES.get((str(chain_id), int(store_id)), city)


def load_stores(conn, scraper: str, chain_id: str, chain_name: str | None, stores,
                keep_existing: bool = False) -> int:
    """Upsert the chain's stores. keep_existing (for the saved lists) only
    fills stores, or fields, that are missing."""
    on_conflict = (
        """SET name = COALESCE(stores.name, EXCLUDED.name),
               sub_chain = COALESCE(stores.sub_chain, EXCLUDED.sub_chain),
               address = COALESCE(stores.address, EXCLUDED.address),
               city = COALESCE(stores.city, EXCLUDED.city),
               zip_code = COALESCE(stores.zip_code, EXCLUDED.zip_code)"""
        if keep_existing else
        """SET name = EXCLUDED.name, sub_chain = EXCLUDED.sub_chain,
               address = EXCLUDED.address,
               -- a city set by hand stays when the chain publishes none
               city = COALESCE(EXCLUDED.city, stores.city),
               zip_code = EXCLUDED.zip_code, updated_at = now()""")
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO chains (chain_id, name, scraper, updated_at)
               VALUES (%s, %s, %s, now())
               ON CONFLICT (chain_id) DO UPDATE
               SET name = COALESCE(EXCLUDED.name, chains.name),
                   scraper = EXCLUDED.scraper, updated_at = now()""",
            (chain_id, chain_name, scraper),
        )
        cur.executemany(
            """INSERT INTO stores (chain_id, store_id, name, sub_chain, address, city, zip_code, updated_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, now())
               ON CONFLICT (chain_id, store_id) DO UPDATE """ + on_conflict,
            [
                (chain_id, s.store_id, s.name, s.sub_chain, s.address,
                 fixed_city(chain_id, s.store_id, store_city(s.city, s.name, s.address)), s.zip_code)
                for s in stores
            ],
        )
        # hand-checked cities win, also over a saved list's existing city
        fixed_city("", 0, None)  # loads the list
        fixes = [(c, chain_id, sid) for (cid, sid), c in (_FIXES or {}).items()
                 if cid == str(chain_id)]
        if fixes:
            cur.executemany("UPDATE stores SET city = %s WHERE chain_id = %s AND store_id = %s", fixes)
    return len(stores)


def _known_chain_id(conn, scraper: str) -> str | None:
    if conn is None:
        return None
    with conn.cursor() as cur:
        cur.execute("""SELECT chain_id FROM chains WHERE scraper = %s
                       ORDER BY (SELECT max(seen_on) FROM products p
                                 WHERE p.chain_id = chains.chain_id) DESC NULLS LAST,
                                (SELECT count(*) FROM products p WHERE p.chain_id = chains.chain_id)
                                DESC LIMIT 1""", (scraper,))
        row = cur.fetchone()
    return row[0] if row else None


def ensure_chain(conn, chain_id: str, scraper: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO chains (chain_id, scraper) VALUES (%s, %s)
               ON CONFLICT (chain_id) DO UPDATE SET scraper = EXCLUDED.scraper""",
            (chain_id, scraper),
        )


PRODUCT_COLUMNS = (
    "chain_id, item_code, item_name, manufacturer, quantity, unit_qty, unit_of_measure, "
    "is_weighted, store_ids, prices, min_price, max_price, stores_count, seen_on"
)


def load_products(conn, chain_id: str, products: dict[str, Packed], stores_seen: set[int], today: date):
    """Write the packed products of one chain.

    Returns (products, store prices, store prices that changed today).
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT store_id FROM stores WHERE chain_id = %s AND updated_at >= %s",
            (chain_id, today - timedelta(days=CARRY_OVER_DAYS)),
        )
        carry_stores = {r[0] for r in cur.fetchall()} - stores_seen
        cur.execute("SELECT item_code, store_ids, prices FROM products WHERE chain_id = %s", (chain_id,))
        previous = {code: dict(zip(sids, prs)) for code, sids, prs in cur.fetchall()}

        pairs = changes = 0
        product_rows = []
        change_rows = []
        for code, entry in products.items():
            merged, changed = merge(
                dict(zip(entry.stores, entry.prices)), previous.pop(code, None), carry_stores
            )
            store_ids = sorted(merged)
            prices = [merged[s] for s in store_ids]
            info = entry.info
            product_rows.append(
                (
                    chain_id, code, info.item_name, info.manufacturer, info.quantity, info.unit_qty,
                    info.unit_of_measure, info.is_weighted, store_ids, prices,
                    _price(min(prices)), _price(max(prices)), len(store_ids), today,
                )
            )
            pairs += len(store_ids)
            if changed:
                change_rows.append((code, changed))
                changes += len(changed)

        # Products no store listed today stay only in stores that had no file today.
        stale_codes = []
        for code, prev in previous.items():
            kept = {s: p for s, p in prev.items() if s in carry_stores}
            if not kept:
                stale_codes.append(code)
                continue
            store_ids = sorted(kept)
            prices = [kept[s] for s in store_ids]
            cur.execute(
                """UPDATE products SET store_ids = %s, prices = %s, min_price = %s, max_price = %s,
                          stores_count = %s WHERE chain_id = %s AND item_code = %s""",
                (store_ids, prices, _price(min(prices)), _price(max(prices)), len(store_ids),
                 chain_id, code),
            )
            pairs += len(store_ids)

        cur.execute(
            f"""CREATE TEMP TABLE IF NOT EXISTS incoming
                AS SELECT {PRODUCT_COLUMNS} FROM products WITH NO DATA"""
        )
        cur.execute("TRUNCATE incoming")
        with cur.copy(f"COPY incoming ({PRODUCT_COLUMNS}) FROM STDIN") as copy:
            for row in product_rows:
                copy.write_row(row)
        cur.execute(
            f"""INSERT INTO products ({PRODUCT_COLUMNS}) SELECT {PRODUCT_COLUMNS} FROM incoming
                ON CONFLICT (chain_id, item_code) DO UPDATE
                SET item_name = EXCLUDED.item_name, manufacturer = EXCLUDED.manufacturer,
                    quantity = EXCLUDED.quantity, unit_qty = EXCLUDED.unit_qty,
                    unit_of_measure = EXCLUDED.unit_of_measure, is_weighted = EXCLUDED.is_weighted,
                    store_ids = EXCLUDED.store_ids, prices = EXCLUDED.prices,
                    min_price = EXCLUDED.min_price, max_price = EXCLUDED.max_price,
                    stores_count = EXCLUDED.stores_count, seen_on = EXCLUDED.seen_on"""
        )
        if stale_codes:
            cur.execute(
                "DELETE FROM products WHERE chain_id = %s AND item_code = ANY(%s)",
                (chain_id, stale_codes),
            )
        # A second run on the same day adds to that day's change rows.
        # The old price of a second run's change is the first run's old price.
        cur.execute(
            """DELETE FROM price_changes WHERE chain_id = %s AND changed_on = %s
               RETURNING item_code, store_ids, prices, old_prices""",
            (chain_id, today),
        )
        day_changes = {
            code: {s: (o, p) for s, p, o in zip(sids, prs, olds)}
            for code, sids, prs, olds in cur.fetchall()
        }
        for code, changed in change_rows:
            day = day_changes.setdefault(code, {})
            for store, (old, new) in changed.items():
                day[store] = (day[store][0] if store in day else old, new)
        with cur.copy(
            "COPY price_changes (chain_id, item_code, changed_on, store_ids, prices, old_prices) FROM STDIN"
        ) as copy:
            for code, by_store in day_changes.items():
                by_store = {s: v for s, v in by_store.items() if v[0] != v[1]}
                if not by_store:
                    continue
                sids = sorted(by_store)
                copy.write_row((chain_id, code, today, sids, [by_store[x][1] for x in sids],
                                [by_store[x][0] for x in sids]))
        cur.execute("DROP TABLE incoming")
    return len(product_rows), pairs, changes


# --------------------------------------------------------------------------- promotions

PROMO_COLUMNS = (
    "chain_id, promotion_id, description, starts_at, ends_at, club, is_club_only, is_coupon, "
    "reward_type, min_qty, max_qty, discounted_price, discounted_unit_price, discount_rate, "
    "min_purchase_amount, item_codes, store_ids, seen_on"
)


def pack_promotions(promo_files: dict[int, Path], today: date) -> dict[str, tuple]:
    """Merge the chain's promo files: one entry per promotion with its stores."""
    promos: dict[str, tuple] = {}
    stores: dict[str, set[int]] = {}
    for name_store_id, path in sorted(promo_files.items()):
        parsed = _parse_or_skip(parse_promo_file, path)
        if parsed is None:
            continue
        store_id = parsed.store_id or name_store_id
        for p in parsed.promotions:
            if not p.promotion_id or not p.item_codes:
                continue
            if p.ends_at is not None and p.ends_at.date() < today:
                continue
            promos.setdefault(p.promotion_id, p)
            stores.setdefault(p.promotion_id, set()).add(store_id)
    return {pid: (p, sorted(stores[pid])) for pid, p in promos.items()}


def load_promotions(conn, chain_id: str, promos: dict[str, tuple], today: date) -> int:
    with conn.cursor() as cur:
        cur.execute("DELETE FROM promotions WHERE chain_id = %s", (chain_id,))
        with cur.copy(f"COPY promotions ({PROMO_COLUMNS}) FROM STDIN") as copy:
            for pid, (p, store_ids) in promos.items():
                copy.write_row((
                    chain_id, pid, p.description, p.starts_at, p.ends_at, p.club, p.is_club_only,
                    p.is_coupon, p.reward_type, p.min_qty, p.max_qty, p.discounted_price,
                    p.discounted_unit_price, p.discount_rate, p.min_purchase_amount,
                    p.item_codes, store_ids, today,
                ))
        set_promo_discounts(cur, chain_id)
    return len(promos)


# "3 ב20.9", "4ב10", "2 ב-10": N units for P shekels.
# The LAST one counts: "קערית 3 ב3 ב10" is 3 for 10.
PROMO_N_FOR_P = r"^.*(?:^|[^\d.])(\d+(?:\.\d+)?)\s*ב\s*-?\s*(\d+(?:\.\d+)?)"

# The promotion's price of ONE unit (one kg for weighed items). Chains fill
# DiscountedPrice either per unit or for the whole minimum quantity (3 units,
# 0.25 kg), so: "N ב P" in the description wins when N is the minimum
# quantity; otherwise take the higher of the two readings that is still below
# the shelf price (the smaller discount), and none when neither is (the
# reward is on another product: "קנה עוף קבל תפוח אדמה").
PROMO_UNIT_SQL = f"""CASE
    WHEN pr.discounted_price IS NULL OR pr.discounted_price <= 0 THEN NULL
    WHEN (regexp_match(pr.description, '{PROMO_N_FOR_P}'))[1]::numeric >= 1
         AND abs((regexp_match(pr.description, '{PROMO_N_FOR_P}'))[1]::numeric
                 - coalesce(pr.min_qty, 1)) < 0.01
         THEN (regexp_match(pr.description, '{PROMO_N_FOR_P}'))[2]::numeric
              / (regexp_match(pr.description, '{PROMO_N_FOR_P}'))[1]::numeric
    -- "200ב30" with a minimum of 0.2 kg: 30 shekels for 200 grams
    WHEN abs((regexp_match(pr.description, '{PROMO_N_FOR_P}'))[1]::numeric / 1000
             - pr.min_qty) < 0.001 AND pr.min_qty < 1
         THEN (regexp_match(pr.description, '{PROMO_N_FOR_P}'))[2]::numeric / pr.min_qty
    ELSE (SELECT max(v.unit) FROM (VALUES (pr.discounted_price),
                                          (pr.discounted_price / nullif(pr.min_qty, 0))) v(unit)
          WHERE v.unit < med.price * 0.98) END"""

# Over this, a "discount" is nearly always a misread promotion, not a deal.
PROMO_MAX_PERCENT = 80


def promo_discount_sql(where: str) -> str:
    return f"""
        WITH med AS MATERIALIZED (
            SELECT p.chain_id, p.item_code,
                   round((percentile_cont(0.5) WITHIN GROUP (ORDER BY u.agorot) / 100.0)::numeric, 2)
                       AS price
            FROM products p CROSS JOIN LATERAL unnest(p.prices) AS u(agorot)
            WHERE (p.chain_id, p.item_code) IN
                  (SELECT chain_id, item_codes[1] FROM promotions pr WHERE {where})
            GROUP BY p.chain_id, p.item_code)
        UPDATE promotions pr SET regular_price = med.price,
               percent_off = CASE
                   WHEN med.price <= 0 THEN NULL
                   WHEN 100 * (1 - ({PROMO_UNIT_SQL}) / med.price)
                        BETWEEN 0.05 AND {PROMO_MAX_PERCENT}
                   THEN round(100 * (1 - ({PROMO_UNIT_SQL}) / med.price), 1) END
        FROM med
        WHERE {where} AND med.chain_id = pr.chain_id AND med.item_code = pr.item_codes[1]"""


def set_promo_discounts(cur, chain_id: str) -> None:
    """Compare each promotion's price of one unit (PROMO_UNIT_SQL) with the
    chain's median shelf price of its first item. percent_off stays empty
    when the numbers don't make sense. One pass over the chain's products, so
    it stays fast for chains with many promotions and stores."""
    # The rows were just copied in: without fresh statistics the planner
    # expects one promotion and re-computes the medians for every row.
    cur.execute("ANALYZE promotions")
    cur.execute(promo_discount_sql("pr.chain_id = %(chain)s"), {"chain": chain_id})


# --------------------------------------------------------------------------- orchestration


def ingest_chain(conn, scraper: str, folder: Path, today: date) -> dict:
    started = time.monotonic()
    stores_file, price_files = pick_latest(folder)
    summary = {"chain": scraper, "stores": 0, "store_files": len(price_files),
               "products": 0, "prices": 0, "changes": 0}

    chain_id = chain_name = None
    store_rows: list = []
    seeded = False
    stores_parsed = _parse_or_skip(parse_stores_file, stores_file) if stores_file else None
    if stores_parsed is not None:
        chain_id, chain_name, store_rows = stores_parsed
    elif (seed := SEED_STORES / f"{scraper}.xml").exists():
        # The chain publishes no Stores file: use the saved list (names and
        # cities only fill stores that have none).
        log.info("%s: no stores file, using the saved store list", scraper)
        chain_id, chain_name, store_rows = parse_stores_file(seed)
        seeded = True
    else:
        log.warning("%s: no stores file found", scraper)
    summary["stores"] = len(store_rows)

    if not price_files:
        if chain_id and conn is not None:
            load_stores(conn, scraper, chain_id, chain_name, store_rows, keep_existing=seeded)
            conn.commit()
        return summary

    file_chain, products, stores_seen = pack_chain(price_files)
    # A chain can publish under two ids (Victory's stores under one, prices
    # under the other; City Market Kiryat Gat the other way round). Keep the
    # id this chain already has in the database, else the prices' id.
    chain_id = _known_chain_id(conn, scraper) or file_chain or chain_id
    if chain_id and conn is not None and store_rows:
        load_stores(conn, scraper, chain_id, chain_name, store_rows, keep_existing=seeded)
    if not chain_id:
        raise RuntimeError("no chain id in the chain's files")
    _, promo_files = pick_latest(folder, "promofull")
    promos = pack_promotions(promo_files, today) if promo_files else {}
    summary["promotions"] = len(promos)
    if conn is None:
        summary["products"] = len(products)
        summary["prices"] = sum(len(p.stores) for p in products.values())
    else:
        ensure_chain(conn, chain_id, scraper)
        n, pairs, changes = load_products(conn, chain_id, products, stores_seen, today)
        if promo_files:
            load_promotions(conn, chain_id, promos, today)
        else:  # keep yesterday's promotions, minus the ones that ended
            conn.execute(
                "DELETE FROM promotions WHERE chain_id = %s AND ends_at < %s", (chain_id, today)
            )
        conn.commit()
        summary.update(products=n, prices=pairs, changes=changes)
    summary["seconds"] = round(time.monotonic() - started)
    return summary


def _connect():
    from pricemap.db import connect

    return connect()


def _record(conn, run_id, **fields) -> None:
    sets = ", ".join(f"{k} = %({k})s" for k in fields)
    with conn.cursor() as cur:
        cur.execute(f"UPDATE ingest_runs SET finished_at = now(), {sets} WHERE id = %(id)s",
                    {**fields, "id": run_id})
    conn.commit()


def ingest_one(scraper: str, dry_run: bool, from_dir: Path | None, today: date) -> dict:
    """Download (today's files, else yesterday's) and load one chain.

    The database connection is opened only after the download, because a
    connection left idle during a long download is closed by the server.
    """
    if from_dir is not None:
        conn = None if dry_run else _connect()
        try:
            return ingest_chain(conn, scraper, from_dir, today)
        finally:
            if conn is not None:
                conn.close()
    for day in (today, today - timedelta(days=1)):
        with tempfile.TemporaryDirectory(prefix=f"dl-{scraper}-") as tmp:
            folder = download(scraper, Path(tmp), day)
            _, price_files = pick_latest(folder)
            if not price_files and day == today:
                log.info("%s: no files for %s yet, trying the day before", scraper, day)
                continue
            if pick_latest(folder)[0] is None:
                folder = _look_back_for_stores(scraper, Path(tmp), day, folder)
            conn = None if dry_run else _connect()
            try:
                summary = ingest_chain(conn, scraper, folder, today)
            finally:
                if conn is not None:
                    conn.close()
            summary["files_date"] = day.isoformat()
            return summary
    raise AssertionError("unreachable")


STORES_LOOK_BACK_DAYS = int(os.environ.get("STORES_LOOK_BACK_DAYS", "30"))


def _look_back_for_stores(scraper: str, tmp: Path, day: date, folder: Path) -> Path:
    """No Stores file today: take the newest one of the last days, so that the
    stores keep their names and cities (some chains publish it rarely)."""
    log.info("%s: no stores file today, looking back %d days", scraper, STORES_LOOK_BACK_DAYS)
    try:
        found = download(scraper, tmp / "stores", day, stores_only_days=STORES_LOOK_BACK_DAYS)
    except Exception as exc:  # noqa: BLE001 - the prices matter more than the store list
        log.info("%s: looking back for a stores file failed: %s", scraper, exc)
        return folder
    stores_file = pick_latest(found)[0]
    if stores_file is not None:
        log.info("%s: using older stores file %s", scraper, stores_file.name)
        shutil.copy(stores_file, folder / stores_file.name)
    return folder


class _WarningCollector(logging.Handler):
    """Keeps the warnings and errors logged while one chain runs (the scraper
    library logs its download problems instead of raising), so that an empty
    run says why in ingest_runs.error."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        try:
            line = f"{record.name}: {record.getMessage()}"
        except Exception:  # noqa: BLE001
            return
        if len(self.lines) < 200:
            self.lines.append(line[:300])

    def text(self) -> str | None:
        # The last lines say the most; keep it short.
        return "\n".join(self.lines[-8:])[:2000] or None


CHAIN_TIMEOUT_MIN = int(os.environ.get("CHAIN_TIMEOUT_MIN", "30"))


def _child(queue, scraper: str, dry_run: bool, from_dir, today: date) -> None:
    # No faulthandler.dump_traceback_later here: dumping the stack from its
    # watchdog thread while the main thread was in C code crashed Shufersal's
    # run (exit code -11, 2026-12-29).
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    notes = _WarningCollector()
    logging.getLogger().addHandler(notes)
    try:
        queue.put(("ok", ingest_one(scraper, dry_run, from_dir, today), notes.text()))
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        queue.put(("error", f"{type(exc).__name__}: {exc}", notes.text()))


def _ingest_with_timeout(scraper: str, dry_run: bool, from_dir, today: date,
                         notes: "_WarningCollector") -> dict:
    """Run one chain in a child process, so a chain site that stalls is cut
    off after CHAIN_TIMEOUT_MIN minutes instead of holding up the others."""
    import multiprocessing
    import queue as queue_mod

    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue()
    proc = ctx.Process(target=_child, args=(queue, scraper, dry_run, from_dir, today))
    proc.start()
    deadline = time.monotonic() + CHAIN_TIMEOUT_MIN * 60
    result = None
    while result is None:
        try:
            result = queue.get(timeout=5)
        except queue_mod.Empty:
            if not proc.is_alive():
                break
            if time.monotonic() > deadline:
                proc.kill()
                proc.join(10)
                raise TimeoutError(f"{scraper}: stopped after {CHAIN_TIMEOUT_MIN} minutes "
                                   "(the chain's site is too slow or stalled)")
    proc.join(30)
    if result is None:
        raise RuntimeError(f"{scraper}: the download process died (exit code {proc.exitcode})")
    kind, payload, child_notes = result
    if child_notes:
        notes.lines.extend(child_notes.splitlines())
    if kind == "error":
        raise RuntimeError(payload)
    return payload


def run(chains: list[str], dry_run: bool, from_dir: Path | None) -> int:
    today = datetime.now(TZ).date()
    if not dry_run:
        from pricemap.db import init_schema

        with _connect() as conn:
            init_schema(conn)

        with _connect() as conn:
            # A run killed from outside (timeout, lost machine) stays "running".
            conn.execute("""UPDATE ingest_runs SET status = 'failed', finished_at = now(),
                                   error = 'never finished (the job was stopped)'
                            WHERE status = 'running' AND started_at < now() - interval '1 day'""")
            conn.commit()

    failures = 0
    for scraper in chains:
        run_id = None
        if not dry_run:
            with _connect() as conn:
                run_id = conn.execute(
                    "INSERT INTO ingest_runs (chain) VALUES (%s) RETURNING id", (scraper,)
                ).fetchone()[0]
                conn.commit()
        notes = _WarningCollector()
        logging.getLogger().addHandler(notes)
        try:
            summary = _ingest_with_timeout(scraper, dry_run, from_dir, today, notes)
            status = "ok" if summary["store_files"] else "empty"
            if status == "empty":
                failures += 1
            log.info("summary %s", summary)
            if not dry_run:
                with _connect() as conn:
                    _record(conn, run_id, status=status, stores_count=summary["store_files"],
                            prices_count=summary["prices"], changes_count=summary["changes"],
                            error=notes.text() if status == "empty" else None)
        except Exception as exc:  # keep going with the other chains
            failures += 1
            log.error("%s failed: %s", scraper, exc)
            traceback.print_exc()
            if not dry_run:
                try:
                    with _connect() as conn:
                        _record(conn, run_id, status="failed",
                                error=(str(exc) + "\n" + notes.text())[:2000])
                except Exception:  # noqa: BLE001 - the failure is already logged
                    log.exception("could not record the failure of %s", scraper)
        finally:
            logging.getLogger().removeHandler(notes)
    log.info("done: %d of %d chains failed or empty", failures, len(chains))
    return failures


def shard(chains: list[str], index: int, count: int) -> list[str]:
    """Part ``index`` of ``count``. Shufersal, by far the largest chain, gets
    shard 0 to itself when there is more than one shard."""
    if count <= 1:
        return list(chains)
    big = [c for c in chains if c == "SHUFERSAL"]
    rest = [c for c in chains if c != "SHUFERSAL"]
    if not big:
        return [c for i, c in enumerate(rest) if i % count == index]
    if index == 0:
        return big
    return [c for i, c in enumerate(rest) if i % (count - 1) == index - 1]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--chain", action="append", help="only these scrapers (repeatable)")
    parser.add_argument("--from-dir", type=Path, help="parse files already on disk instead of downloading")
    parser.add_argument("--dry-run", action="store_true", help="parse only, do not write to the database")
    parser.add_argument("--list-chains", action="store_true")
    parser.add_argument("--shard", default="0/1",
                        help="run part i of n of the chains, e.g. 2/4 (for parallel jobs)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.list_chains:
        print("\n".join(active_scrapers()))
        return 0

    env_chains = os.environ.get("INGEST_CHAINS", "").replace(",", " ").split()
    if args.chain or env_chains:
        chains = [c.upper() for c in (args.chain or env_chains)]
    else:
        chains = load_config(args.config)
    index, count = (int(x) for x in args.shard.split("/"))
    chains = shard(chains, index, count)
    log.info("chains in this run: %s", ", ".join(chains))
    if not chains:
        return 0
    failures = run(chains, args.dry_run, args.from_dir)
    return 1 if failures == len(chains) else 0


if __name__ == "__main__":
    sys.exit(main())
