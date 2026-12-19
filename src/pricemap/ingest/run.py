"""Daily ingest: download price-transparency files and load them into Postgres.

Usage:
    python -m pricemap.ingest.run                  # all chains in config/tracked.yaml
    python -m pricemap.ingest.run --chain SHUFERSAL
    python -m pricemap.ingest.run --from-dir dumps/Shufersal --chain SHUFERSAL --dry-run
    python -m pricemap.ingest.run --list-chains
"""

from __future__ import annotations

import argparse
import io
import logging
import re
import sys
import tempfile
import traceback
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from pricemap.ingest.parse import (
    PriceFile,
    file_kind,
    file_timestamp,
    iter_files,
    parse_price_file,
    parse_stores_file,
)

log = logging.getLogger("pricemap.ingest")
TZ = ZoneInfo("Asia/Jerusalem")
DEFAULT_CONFIG = Path("config") / "tracked.yaml"  # relative to the repo root


# --------------------------------------------------------------------------- config


def load_config(path: Path) -> list[dict]:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    chains = []
    for entry in data.get("chains") or []:
        stores = entry.get("stores") or []
        if isinstance(stores, str):
            if stores.strip().lower() != "all":
                raise ValueError(f"stores must be a list or 'all', got {stores!r}")
            stores = "all"
        else:
            stores = sorted({int(s) for s in stores})
        chains.append({"scraper": entry["scraper"].strip().upper(), "stores": stores})
    return chains


def file_regex(stores) -> str | None:
    if stores == "all":
        return None
    if not stores:
        return r"(?i)^stores?"
    ids = "|".join(str(s) for s in stores)
    # The store id is the number right before the timestamp, e.g.
    # PriceFull<chain>-<store>-202612190300 or PriceFull<chain>-<sub>-<store>-20261219-0300
    return rf"(?i)(^stores?|^pricefull\d*-(?:\d+-)?0*(?:{ids})-20\d{{6}})"


# --------------------------------------------------------------------------- download


def download(scraper: str, stores, target: Path) -> Path:
    """Download the chain's Stores file and PriceFull files into ``target``."""
    from il_supermarket_scarper import FileTypesFilters, ScarpingTask
    from il_supermarket_scarper.utils import DumpFolderNames

    types = [FileTypesFilters.STORE_FILE.name]
    if stores:
        types.append(FileTypesFilters.PRICE_FULL_FILE.name)
    task = ScarpingTask(
        enabled_scrapers=[scraper],
        files_types=types,
        file_name_regex=file_regex(stores),
        multiprocessing=1,
        output_configuration={"output_mode": "disk", "base_storage_path": str(target)},
        status_configuration={"database_type": "json", "base_path": str(target / "status")},
    )
    task.start(single_pass=True)
    task.join()
    return target / DumpFolderNames[scraper].value


# --------------------------------------------------------------------------- selection


def pick_latest(folder: Path):
    """Return (latest stores file, {store_id: latest PriceFull file})."""
    stores_files = []
    price_files: dict[int, tuple[str, Path]] = {}
    for path in iter_files(folder):
        kind = file_kind(path.name)
        if kind == "stores":
            stores_files.append((file_timestamp(path.name), path))
        elif kind == "pricefull":
            store_id = store_id_from_name(path.name)
            if store_id is None:
                continue
            stamp = file_timestamp(path.name)
            if store_id not in price_files or stamp > price_files[store_id][0]:
                price_files[store_id] = (stamp, path)
    latest_stores = max(stores_files)[1] if stores_files else None
    return latest_stores, {sid: p for sid, (_, p) in price_files.items()}


def store_id_from_name(name: str) -> int | None:
    # PriceFull<chain>-<store>-<timestamp> or PriceFull<chain>-<sub>-<store>-<date>-<time>
    match = re.search(r"-(\d+)-20\d{6}", name)
    return int(match.group(1)) if match else None


# --------------------------------------------------------------------------- load

_CITIES: dict[int, str] | None = None


def city_name(value: str | None) -> str | None:
    """Some chains publish the CBS locality code instead of the city name."""
    global _CITIES
    if value is None or not value.strip().isdigit():
        return value
    if _CITIES is None:
        import csv

        path = Path(__file__).with_name("cities.csv")
        with path.open(encoding="utf-8") as f:
            _CITIES = {int(r["code"]): r["name"] for r in csv.DictReader(f)}
    return _CITIES.get(int(value), value)



def _copy_text(value) -> str:
    if value is None:
        return r"\N"
    text = str(value)
    return text.replace("\\", "\\\\").replace("\t", " ").replace("\n", " ").replace("\r", " ")


def load_stores(conn, scraper: str, chain_id: str, chain_name: str | None, stores) -> int:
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
               ON CONFLICT (chain_id, store_id) DO UPDATE
               SET name = EXCLUDED.name, sub_chain = EXCLUDED.sub_chain,
                   address = EXCLUDED.address, city = EXCLUDED.city,
                   zip_code = EXCLUDED.zip_code, updated_at = now()""",
            [
                (chain_id, s.store_id, s.name, s.sub_chain, s.address, city_name(s.city), s.zip_code)
                for s in stores
            ],
        )
    return len(stores)


def load_prices(conn, chain_id: str, store_id: int, parsed: PriceFile, today: date) -> tuple[int, int]:
    """Upsert one store's full price list. Returns (rows, price changes)."""
    # Last row wins when a file lists the same item twice.
    rows = {row.item_code: row for row in parsed.items}
    buf = io.StringIO()
    for r in rows.values():
        buf.write(
            "\t".join(
                _copy_text(v)
                for v in (
                    r.item_code, r.item_name, r.manufacturer, r.quantity, r.unit_qty,
                    r.unit_of_measure, r.is_weighted, r.price, r.unit_price, r.price_updated_at,
                )
            )
            + "\n"
        )
    with conn.cursor() as cur:
        cur.execute(
            """CREATE TEMP TABLE IF NOT EXISTS incoming (
                   item_code TEXT, item_name TEXT, manufacturer TEXT, quantity NUMERIC,
                   unit_qty TEXT, unit_of_measure TEXT, is_weighted BOOLEAN,
                   price NUMERIC(10,2), unit_price NUMERIC(12,4), price_updated_at TIMESTAMP
               ) ON COMMIT DELETE ROWS"""
        )
        with cur.copy("COPY incoming FROM STDIN") as copy:
            copy.write(buf.getvalue())
        cur.execute(
            """INSERT INTO price_history (chain_id, store_id, item_code, valid_from, price, unit_price)
               SELECT %(chain)s, %(store)s, i.item_code, %(today)s, i.price, i.unit_price
               FROM incoming i
               LEFT JOIN prices p
                 ON p.chain_id = %(chain)s AND p.store_id = %(store)s AND p.item_code = i.item_code
               WHERE p.price IS DISTINCT FROM i.price
               ON CONFLICT (chain_id, store_id, item_code, valid_from)
               DO UPDATE SET price = EXCLUDED.price, unit_price = EXCLUDED.unit_price""",
            {"chain": chain_id, "store": store_id, "today": today},
        )
        changes = cur.rowcount
        cur.execute(
            """INSERT INTO prices (chain_id, store_id, item_code, item_name, manufacturer, quantity,
                                   unit_qty, unit_of_measure, is_weighted, price, unit_price,
                                   price_updated_at, seen_on)
               SELECT %(chain)s, %(store)s, item_code, item_name, manufacturer, quantity, unit_qty,
                      unit_of_measure, is_weighted, price, unit_price, price_updated_at, %(today)s
               FROM incoming
               ON CONFLICT (chain_id, store_id, item_code) DO UPDATE
               SET item_name = EXCLUDED.item_name, manufacturer = EXCLUDED.manufacturer,
                   quantity = EXCLUDED.quantity, unit_qty = EXCLUDED.unit_qty,
                   unit_of_measure = EXCLUDED.unit_of_measure, is_weighted = EXCLUDED.is_weighted,
                   price = EXCLUDED.price, unit_price = EXCLUDED.unit_price,
                   price_updated_at = EXCLUDED.price_updated_at, seen_on = EXCLUDED.seen_on""",
            {"chain": chain_id, "store": store_id, "today": today},
        )
        # Items missing from today's full file are no longer sold in this store.
        cur.execute(
            "DELETE FROM prices WHERE chain_id = %s AND store_id = %s AND seen_on < %s",
            (chain_id, store_id, today),
        )
        cur.execute(
            """INSERT INTO stores (chain_id, store_id, tracked) VALUES (%s, %s, true)
               ON CONFLICT (chain_id, store_id) DO UPDATE SET tracked = true""",
            (chain_id, store_id),
        )
    return len(rows), changes


# --------------------------------------------------------------------------- orchestration


def ingest_chain(conn, scraper: str, stores, folder: Path, today: date) -> dict:
    stores_file, price_files = pick_latest(folder)
    summary = {"chain": scraper, "stores": 0, "prices": 0, "changes": 0, "store_files": 0}

    chain_id = None
    if stores_file is not None:
        chain_id, chain_name, store_rows = parse_stores_file(stores_file)
        if chain_id and conn is not None:
            summary["stores"] = load_stores(conn, scraper, chain_id, chain_name, store_rows)
            conn.commit()
        elif chain_id:
            summary["stores"] = len(store_rows)
    else:
        log.warning("%s: no stores file found", scraper)

    wanted = None if stores == "all" else set(stores)
    for store_id, path in sorted(price_files.items()):
        if wanted is not None and store_id not in wanted:
            continue
        parsed = parse_price_file(path)
        file_chain = parsed.chain_id or chain_id
        file_store = parsed.store_id or store_id
        if not file_chain:
            log.warning("%s: no chain id in %s, skipped", scraper, path.name)
            continue
        if conn is None:
            n, c = len(parsed.items), 0
        else:
            n, c = load_prices(conn, file_chain, file_store, parsed, today)
            conn.commit()
        summary["prices"] += n
        summary["changes"] += c
        summary["store_files"] += 1
        log.info("%s store %s: %d items, %d price changes", scraper, file_store, n, c)

    if wanted:
        missing = wanted - set(price_files)
        if missing:
            log.warning("%s: no PriceFull file for stores %s", scraper, sorted(missing))
    return summary


def run(chains: list[dict], dry_run: bool, from_dir: Path | None) -> int:
    today = datetime.now(TZ).date()
    conn = None
    if not dry_run:
        from pricemap.db import connect, init_schema

        conn = connect()
        init_schema(conn)

    failures = 0
    for entry in chains:
        scraper, stores = entry["scraper"], entry["stores"]
        run_id = None
        if conn is not None:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO ingest_runs (chain) VALUES (%s) RETURNING id", (scraper,))
                run_id = cur.fetchone()[0]
            conn.commit()
        try:
            if from_dir is not None:
                summary = ingest_chain(conn, scraper, stores, from_dir, today)
            else:
                with tempfile.TemporaryDirectory(prefix=f"dl-{scraper}-") as tmp:
                    folder = download(scraper, stores, Path(tmp))
                    summary = ingest_chain(conn, scraper, stores, folder, today)
            status = "ok" if summary["stores"] or summary["store_files"] else "empty"
            if status == "empty":
                failures += 1
            log.info("summary %s", summary)
            if conn is not None:
                with conn.cursor() as cur:
                    cur.execute(
                        """UPDATE ingest_runs SET finished_at = now(), status = %s, stores_count = %s,
                               prices_count = %s, changes_count = %s WHERE id = %s""",
                        (status, summary["stores"], summary["prices"], summary["changes"], run_id),
                    )
                conn.commit()
        except Exception as exc:  # keep going with the other chains
            failures += 1
            log.error("%s failed: %s", scraper, exc)
            traceback.print_exc()
            if conn is not None:
                conn.rollback()
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE ingest_runs SET finished_at = now(), status = 'failed', error = %s WHERE id = %s",
                        (str(exc)[:2000], run_id),
                    )
                conn.commit()
    if conn is not None:
        conn.close()
    return failures


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--chain", action="append", help="only these scrapers (repeatable)")
    parser.add_argument("--from-dir", type=Path, help="parse files already on disk instead of downloading")
    parser.add_argument("--dry-run", action="store_true", help="parse only, do not write to the database")
    parser.add_argument("--list-chains", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.list_chains:
        from il_supermarket_scarper import ScraperFactory

        for name in ScraperFactory.all_active():
            print(getattr(name, "name", name))
        return 0

    chains = load_config(args.config)
    if args.chain:
        wanted = {c.upper() for c in args.chain}
        chains = [c for c in chains if c["scraper"] in wanted] or [
            {"scraper": c, "stores": []} for c in wanted
        ]
    failures = run(chains, args.dry_run, args.from_dir)
    return 1 if failures == len(chains) else 0


if __name__ == "__main__":
    sys.exit(main())
