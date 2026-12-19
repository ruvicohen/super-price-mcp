# super-price-mcp

An MCP server that returns supermarket shelf prices in Israel, so an agent
(Claude or any MCP client) can track the products you care about.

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
| `data_status` | Last ingest per chain, row counts, latest price date |
| `list_chains` | Chains with store counts |
| `find_stores(city, chain, name, tracked_only)` | Stores and their ids |
| `search_products(query_text, chain, city)` | Item codes matching a Hebrew name or barcode, with min/max price |
| `get_prices(item_codes, chain, city, store_ids)` | Current price per store, cheapest first |
| `get_price_history(item_code, chain, store_ids, days)` | Price changes over time |
| `add_to_watchlist` / `remove_from_watchlist` / `get_watchlist` | Personal list of tracked items with today's min/max |

Prices are shelf prices in ILS without promotions.

## Choosing what to collect

All chains, all stores is tens of millions of rows, so `config/tracked.yaml`
lists the chains and store ids to keep. With `stores: []` only the chain's
store list is saved; use `find_stores` to look up ids and add them.

## Setup

1. **Database**: create a free project at [Neon](https://neon.com) and copy
   the connection string (`postgresql://...?...sslmode=require`).
2. **GitHub secret**: repo Settings > Secrets and variables > Actions >
   New secret `DATABASE_URL` = the connection string.
3. **First ingest**: Actions > *Daily price ingest* > Run workflow. It then
   runs every day by itself.
4. **Render**: New > Blueprint > this repo. Paste `DATABASE_URL` when asked.
   Render generates `MCP_API_KEY`; copy it from the service's Environment tab.
5. **Connect the agent** to `https://<service>.onrender.com/mcp` with header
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
python -m pricemap.ingest.run --chain SHUFERSAL      # one chain
python -m pricemap.ingest.run --list-chains
python -m pricemap.server.app                        # http://localhost:8000/mcp
TEST_DATABASE_URL=postgresql://... pytest
```

## Data model

- `chains`, `stores` (with `tracked` = prices are collected)
- `prices`: latest price per chain, store and item code
- `price_history`: one row per price change, not per day
- `watchlist`, `ingest_runs`
