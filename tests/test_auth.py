import os
from datetime import date
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    not os.environ.get("TEST_DATABASE_URL"), reason="needs TEST_DATABASE_URL"
)
FIX = Path(__file__).parent / "fixtures"
HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}


def data(response):
    import json

    result = response.json()["result"]
    if "structuredContent" in result:
        value = result["structuredContent"]
        return value.get("result", value)
    texts = [json.loads(c["text"]) for c in result["content"]]
    return texts[0] if len(texts) == 1 else texts


def call(client, name, args, key):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": name, "arguments": args}}
    return client.post(f"/mcp?key={key}", json=body, headers=HEADERS)


@pytest.fixture()
def client(monkeypatch):
    import psycopg
    from starlette.testclient import TestClient

    from pricemap.db import SCHEMA
    from pricemap.ingest.run import ingest_chain

    url = os.environ["TEST_DATABASE_URL"]
    monkeypatch.setenv("DATABASE_URL", url)
    with psycopg.connect(url) as conn:
        conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        conn.execute(SCHEMA)
        conn.commit()
        ingest_chain(conn, "SHUFERSAL", FIX / "Shufersal", date.today())
    from pricemap.server import app as server

    monkeypatch.setattr(server, "PER_MINUTE_LIMIT", 1000)
    with TestClient(server.ApiKeyMiddleware(server.mcp.streamable_http_app(
            stateless_http=True, json_response=True, host="0.0.0.0"), "admin-secret")) as c:
        yield c


def test_keys_limits_and_private_watchlists(client):
    assert client.get("/health").status_code == 200
    assert call(client, "data_status", {}, "wrong").status_code == 401

    r = call(client, "create_api_key", {"name": "dani", "daily_limit": 3}, "admin-secret")
    key = data(r)["key"]
    assert key.startswith("spm_")

    # A user key cannot manage keys.
    r = call(client, "create_api_key", {"name": "x"}, key)
    assert r.json()["result"]["isError"] is True

    # Watchlists are per key.
    call(client, "add_to_watchlist", {"item_code": "7290004131074"}, key)
    mine = call(client, "get_watchlist", {}, "admin-secret").json()["result"]
    assert mine["content"] == [] or data(call(client, "get_watchlist", {}, "admin-secret")) == []

    # The 3rd tool call of the day is allowed, the 4th refused; the admin key has no limit.
    assert call(client, "data_status", {}, key).status_code == 200
    assert call(client, "data_status", {}, key).status_code == 429
    assert call(client, "data_status", {}, "admin-secret").status_code == 200

    keys = data(call(client, "list_api_keys", {}, "admin-secret"))
    keys = keys if isinstance(keys, list) else [keys]
    assert keys[0]["calls_today"] == 3

    call(client, "update_api_key", {"name": "dani", "active": False}, "admin-secret")
    assert call(client, "data_status", {}, key).status_code == 401


def test_key_in_headers_and_unencoded_plus(client, monkeypatch):
    from pricemap.server import app as server

    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
    mw = client.app
    monkeypatch.setattr(mw, "api_key", "a+b/c=")
    assert client.post("/mcp", json=body, headers={**HEADERS, "Authorization": "Bearer a+b/c="}).status_code == 200
    assert client.post("/mcp", json=body, headers={**HEADERS, "X-API-Key": "a+b/c="}).status_code == 200
    assert client.post("/mcp?key=a+b/c=", json=body, headers=HEADERS).status_code == 200
    assert client.post("/mcp", json=body, headers=HEADERS).status_code == 200  # guest
    monkeypatch.setattr(server, "PUBLIC_ACCESS", False)
    r = client.post("/mcp", json=body, headers=HEADERS)
    assert r.status_code == 401 and r.headers["www-authenticate"].startswith("Bearer")


def test_guests_without_key(client, monkeypatch):
    from pricemap.server import app as server

    monkeypatch.setattr(server, "PUBLIC_DAILY_LIMIT", 2)
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "data_status", "arguments": {}}}
    assert client.post("/mcp", json=body, headers=HEADERS).status_code == 200
    # Guests cannot use the admin tools.
    admin = {**body, "params": {"name": "list_api_keys", "arguments": {}}}
    assert client.post("/mcp", json=admin, headers=HEADERS).json()["result"]["isError"] is True
    # The daily limit is per IP address; another address has its own.
    assert client.post("/mcp", json=body, headers=HEADERS).status_code == 429
    other = {**HEADERS, "X-Forwarded-For": "203.0.113.9"}
    assert client.post("/mcp", json=body, headers=other).status_code == 200
    # Guests have no watchlist (they may share an address).
    watch = {**body, "params": {"name": "get_watchlist", "arguments": {}}}
    assert client.post("/mcp", json=watch, headers=other).json()["result"]["isError"] is True
    # A total for all guests together.
    monkeypatch.setattr(server, "PUBLIC_TOTAL_DAILY_LIMIT", 3)
    third = {**HEADERS, "X-Forwarded-For": "203.0.113.10"}
    assert client.post("/mcp", json=body, headers=third).status_code == 429
    # A wrong key is still refused.
    assert client.post("/mcp?key=typo", json=body, headers=HEADERS).status_code == 401
