# super-price-mcp

An MCP server that returns supermarket shelf prices in Israel, so an agent
(Claude or any MCP client) can track the products you care about.

Website with examples and connection guides (Hebrew): `docs/index.html`, meant for GitHub Pages at
https://ruvicohen.github.io/super-price-mcp/

The data comes from the files every chain must publish under the price
transparency law (the chain links listed by the Consumer Protection and Fair
Trade Authority). A daily job downloads them and updates Postgres; the MCP
server only reads the database and returns raw data. Comparing, alerting and
deciding is the agent's job.

```
GitHub Actions (daily 05:00 IL)          Render web service
  il-supermarket-scraper  ──►  Postgres  ◄──  MCP server  ◄──  Claude / agent
  parse Stores + PriceFull     (Neon)          /mcp
```

## MCP tools

| Tool | Returns |
| --- | --- |
| `data_status` | Chains (exact names, stores, products, prices date), last ingest per chain, stale chains, totals |
| `find_stores(city, chain, name)` | Stores and their ids (ids are per chain) |
| `find_products(query_text, city, chain, store_ids, limit)` | Broad search: every product whose name or manufacturer contains the words (prefix letters dropped, saved aliases included, a barcode's names in every chain, `\|` for alternatives, fuzzy fallback), with price_date and price per liter/kg, unit or meter, with a `hint` when results look cut or incomplete; the model filters |
| `add_alias(word, alias)` / `list_aliases(word)` / `remove_alias(word, alias)` | Other names of a search word (e.g. אקסל ↔ XL) used by find_products and get_promotions; removing is owner-only |
| `compare_basket(items, city, chain, store_ids, max_stores)` | Basket comparison: cheapest matching product per line in every store of the area; ranks only stores that have every line, lists missing lines and the product picked per line |
| `get_prices(item_codes, chain, city, store_ids)` | Current price in every store, cheapest first |
| `compare_chains(item_codes, city)` | Min/max/average price per chain |
| `get_price_history(item_code, chain, store_ids, days)` | Price changes per store (old and new price) |
| `get_promotions(item_codes, query_text, chain, city, store_ids, include_club_only, include_coupons)` | Promotions running today, with the regular price for comparison |
| `get_price_drops(days, chain, city, min_percent)` | Recent shelf price cuts |
| `add_to_watchlist` / `remove_from_watchlist` / `get_watchlist` | Personal list (per key) with today's min/max and cheapest store |
| `create_api_key` / `list_api_keys` / `update_api_key` | Owner only: keys for other people |

Who sees what: without a key, 11 tools (everything above except the watchlist, remove_alias and the key tools); a personal key adds the watchlist; the owner's key (MCP_API_KEY) sees all. A chain filter such as "יש חסד" or "שירה מרקט" narrows to that sub-chain's stores.

Prices are shelf prices in ILS; promotions come from the chains' PromoFull files and are listed separately.

## Sharing with other people

`MCP_API_KEY` is the owner's key, with no limits. To let someone else use the
server, ask your agent (connected with the owner's key) to run:

- `create_api_key(name, daily_limit=200)`: returns their key and connector URL (shown once)
- `list_api_keys()`: each key's limit and calls today and in the last 7 days
- `update_api_key(name, daily_limit, active)`: change the limit or turn a key off

Other keys are limited to `daily_limit` tool calls a day and 30 requests a
minute (`PER_MINUTE_LIMIT` env var), and each key has its own watchlist. Only
the owner's key can manage keys.

## What is collected

Every store of every chain in `config/tracked.yaml` (`chains: all` by default),
with the price of every product in every store. To fit a free 1 GB database,
each product is stored once per chain with its stores and prices packed into
arrays: all 427 Shufersal stores (2.3 million store prices) take about 35 MB,
plus about 20 MB of history on the first day. History keeps only changes.

## Setup

1. **Database**: create a free project at [Neon](https://neon.com) and copy
   the connection string (`postgresql://...?...sslmode=require`).
2. **GitHub secret**: repo Settings > Secrets and variables > Actions >
   New secret `DATABASE_URL` = the connection string.
3. **First ingest**: Actions > *Daily price ingest* > Run workflow. It then
   runs every day by itself.
4. **Render**: New > Blueprint > this repo. Paste `DATABASE_URL` when asked.
   Render generates `MCP_API_KEY`; copy it from the service's Environment tab.
5. **Connect the agent** to `https://<service>.onrender.com/mcp`. In claude.ai: Add custom connector, sign-in method **API key**, paste `MCP_API_KEY`. Other clients: header
   `Authorization: Bearer <MCP_API_KEY>`, or, for clients that only take a URL,
   `https://<service>.onrender.com/mcp?key=<MCP_API_KEY>`.

   Claude Code:
   ```
   claude mcp add --transport http super-prices https://<service>.onrender.com/mcp \
     --header "Authorization: Bearer <MCP_API_KEY>"
   ```

The free Render plan sleeps after 15 minutes idle, so the first call after a
pause takes up to a minute.

## Local development

```
pip install -e ".[server,ingest,dev]"
export DATABASE_URL=postgresql://...
python -m pricemap.ingest.run --chain SHUFERSAL      # one chain, all its stores
python -m pricemap.ingest.run --list-chains
python -m pricemap.server.app                        # http://localhost:8000/mcp
TEST_DATABASE_URL=postgresql://... pytest
```

## Data model

- `chains`, `stores`
- `products`: one row per chain and item code; `store_ids[i]` sells it at `prices[i]` agorot
- `price_changes`: per chain, item and day, only the stores whose price changed (old and new price)
- `promotions`: one row per chain and promotion, with its item codes and stores
- `watchlist` (per key), `api_keys` (sha256 of each key), `api_usage`, `ingest_runs`
