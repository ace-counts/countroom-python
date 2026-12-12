# Countroom Python SDK (`countroom`)

[![CI](https://github.com/ace-counts/countroom-python/actions/workflows/ci.yml/badge.svg)](https://github.com/ace-counts/countroom-python/actions/workflows/ci.yml)
[![PyPI version](https://img.shields.io/pypi/v/countroom.svg)](https://pypi.org/project/countroom/)
[![Python versions](https://img.shields.io/pypi/pyversions/countroom.svg)](https://pypi.org/project/countroom/)
[![PyPI downloads](https://img.shields.io/pypi/dm/countroom.svg)](https://pypi.org/project/countroom/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Official Python SDK for the **[Countroom Market Data & Arbitrage API](https://countroom.org/api)** — a read-only cross-venue discovery and screening feed covering **59 CEX, DEX, and RWA venues** (spot, perpetuals, margin borrow, transfer networks, L2 order books, normalized funding rates, and live spreads).

- **Sync & Async REST** (`CountroomClient`, `AsyncCountroomClient`) covering all 27 allowlisted REST routes.
- **Stateful WebSocket v2** (`CountroomStream` for `wss://countroom.org/api/v2/ws`) with view clamping, pre-ack frame discarding, strict `seq == last_seq + 1` continuity, jittered reconnect, and immediate halt on fatal close codes (`4001`, `4009`) or terminal HTTP `429` quota refusals.
- **Quota-aware by default**: built-in in-memory `ETag` / `If-None-Match` (`304 Not Modified`) caching, bounded `Retry-After` retries exclusively on `key_rate` / `key_history_rate`, and immediate `CountroomQuotaError` on `daily_quota` or `key_ip_limit`.
- **Financial data safety**: exact `Decimal` parsing (`parse_decimal` never coerces `None` or `""` to `0`) and built-in opportunity hygiene (`BLOCKING_FLAGS`, `is_clean_opportunity`).
- **Read-only by design**: no trading endpoints and no exchange API keys accepted. Pair with direct exchange WebSockets for execution.

> Machine-readable API spec: [`https://countroom.org/llms-api.txt`](https://countroom.org/llms-api.txt) · OpenAPI 3.1: [`https://countroom.org/openapi.json`](https://countroom.org/openapi.json) · Hosted MCP: [`https://countroom.org/mcp`](https://countroom.org/mcp)

---

## Installation

Requires **Python 3.10+**.

### From GitHub (available now, before PyPI publish)

```bash
pip install "git+https://github.com/ace-counts/countroom-python.git"
```

Or pin an exact commit / release tag for reproducible builds:

```bash
pip install "git+https://github.com/ace-counts/countroom-python.git@d6e70b8a7ce9bb52d51e7a4cfc0f48ad7c9e9bac"
```

### From PyPI (once `0.1.0` is published)

```bash
pip install countroom
```

---

## Zero-Key Public Mode

Three endpoints work immediately with **no API key**: `/api/v1/venues`, `/api/v1/preview`, and `/api/v1/status`.

```python
from countroom import CountroomClient, parse_decimal

with CountroomClient() as client:
    status = client.get_status()
    print(f"Feed state: {status['state']} ({status['liveFeeds']} live feeds)")

    venues = client.get_venues()
    for v in venues["venues"][:5]:
        for m in v["markets"]:
            taker = parse_decimal(m["takerFee"])  # None if unverified — never 0
            print(f"{v['venue']}:{m['market']} live={m['live']} taker={taker}")

    preview = client.get_preview()
    print(f"Tracking {preview['total']} live spreads (top {len(preview['rows'])} masked preview)")
```

---

## API Access & Authentication

Full access to all 27 REST routes, the live `/api/v2/ws` stream, and Hosted Remote MCP (`https://countroom.org/mcp`) is **$100/mo** at **[https://countroom.org/api](https://countroom.org/api)**.

Set your read-only `cr_live_...` key in the environment (never pass keys in URL query parameters — the server rejects query keys with `400 key_in_query`):

```bash
export COUNTROOM_API_KEY="cr_live_..."
```

Both clients automatically load `COUNTROOM_API_KEY` and send `Authorization: Bearer <key>` only via HTTP/WS headers:

```python
from countroom import CountroomClient, is_clean_opportunity, parse_decimal

with CountroomClient() as client:
    btc = client.get_opportunities("BTC")
    for row in btc["rows"]:
        if not is_clean_opportunity(row):
            continue
        buy_px = parse_decimal(row["buy"]["price"])
        sell_px = parse_decimal(row["sell"]["price"])
        print(f"{row['kind']} {row['buy']['venue']}@{buy_px} -> {row['sell']['venue']}@{sell_px} net={row['netPct']}%")
```

Async usage is identical with `AsyncCountroomClient`:

```python
import asyncio
from countroom import AsyncCountroomClient

async def main() -> None:
    async with AsyncCountroomClient() as client:
        books = await client.get_books("binance:spot:BTCUSDT", "bybit:perp:BTCUSDT")
        # Depth objects carry recvTs (ms), not updatedAt.
        if books["buy"] is not None:
            print("Buy top bid:", books["buy"]["bids"][0], "recvTs:", books["buy"]["recvTs"])

asyncio.run(main())
```

### API Access Quotas (Owner-Keyed)

| Resource | Limit | SDK Behavior |
|---|---|---|
| Live REST bucket | 5 req/s (burst 15) | Bounded retries with `Retry-After` on `429 key_rate` |
| History REST bucket | 1 req/s (burst 3) | Bounded retries with `Retry-After` on `429 key_history_rate` |
| Daily transfer cap | 8 GiB / UTC day (HTTP + WS) | ETag / `304` cache enabled; immediate `CountroomQuotaError` on `daily_quota` |
| Rolling IP window | 3 IPv4 `/32` or IPv6 `/64` / 30m | Immediate `CountroomQuotaError` on `key_ip_limit` |
| Active `/api/v2/ws` sockets | 2 concurrent per key | Immediate `CountroomStreamFatalError` on close `4009` / `4001` |
| L2 order book watches | 5 concurrent pairs (60s TTL) | `/api/v1/books` and `/api/v1/chart/spread` |

---

## Stateful WebSocket v2 (`/api/v2/ws`)

`CountroomStream` handles the full stateful view protocol:

1. Connects to `wss://countroom.org/api/v2/ws` with `Authorization: Bearer <key>`.
2. Sends a `view` frame immediately (automatically clamping `limit <= 500`, `bases <= 20`, `keep <= 20`, `prefetch <= 20`).
3. Discards all frames received before the matching `{"type": "ack", "id": ...}`.
4. Applies `snapshot` (replaces local `rows` dict and sets `last_seq`), `delta` (enforces `seq == last_seq + 1`, applies `upsert`, deletes `remove` and `leave`), and `fill` frames.
5. Reconnects with jittered exponential backoff on network drops or sequence gaps, and **halts immediately** raising `CountroomStreamFatalError` on close code `4001` (revoked/expired/daily quota) or `4009` (evicted by a 3rd socket), and `CountroomQuotaError` on terminal HTTP `429` handshake refusals (`daily_quota`, `key_ip_limit`).

```python
import asyncio
from countroom import (
    CountroomStream,
    CountroomStreamFatalError,
    is_clean_opportunity,
    parse_decimal,
)

async def run() -> None:
    stream = CountroomStream(
        limit=500,
        group=False,
        filters={
            "kinds": ["spot-spot", "spot-perp", "perp-spot", "perp-perp", "spot-margin", "perp-margin"],
            "assetClasses": ["crypto"],
            "minEntryPct": 0.3,
            "minTopUsd": 100,
            "size": "best",
            "hideStale": True,
            "hideRFQ": True,
        },
        sort={"key": "net", "dir": "desc"},
    )

    try:
        async with stream:
            async for event in stream:
                clean = [r for r in event.rows.values() if is_clean_opportunity(r)]
                print(f"{event.kind} seq={event.seq} matching={event.matching} clean={len(clean)}")
                for row in clean[:3]:
                    buy_px = parse_decimal(row["buy"]["price"])
                    sell_px = parse_decimal(row["sell"]["price"])
                    print(f"  {row['base']} {row['kind']} {buy_px} -> {sell_px} net={row.get('netPct')}%")
    except CountroomStreamFatalError as exc:
        print(f"Halted on WS close {exc.code}: {exc.close_reason}")

asyncio.run(run())
```

---

## Hard Data Invariants

Always respect these invariants when building on Countroom data:

1. **Exact decimal strings — never `float64`**: `Leg.price`, `Leg.qty`, `Leg.closePrice`, `Leg.mark`, `Leg.borrowHourlyRate`, `Leg.borrowPool`, `Leg.maxOrderQty`, `Leg.maxPositionNotional`, `Leg.priceFloor`, `Leg.priceCeiling`, `Depth.bids/asks` levels, and withdraw/borrow rates are exact venue decimal strings. Parse them with `parse_decimal()`.
2. **Strict `null` provenance — never coerce to `0`**: Unknown fees, exit spreads, depth fills, funding, or volume are `None` (or `""` for absent `closePrice`). `parse_decimal(None)` and `parse_decimal("")` return `None`, never `Decimal("0")`.
3. **Safety flags & coin identity**: Always filter with `is_clean_opportunity(row)`, which rejects any row containing a flag in `BLOCKING_FLAGS` (`stale`, `transfer_blocked`, `coin_mismatch`, `index_gap`, `verify_asset`, `persistent_gap`, `underlying_closed`, `rfq`) or where `identity.verdict == "different"`.
4. **Timestamp units**: Most timestamps (`ts`, `openedAt`, `updatedAt`, `recvTs`, `nextFunding`, `delistAt`) are **Unix milliseconds**. Exception: `from_ts` and `to_ts` on `get_spread_chart()` and `get_funding_history()`, plus chart `t` arrays, are **Unix seconds**.
5. **Field placement details**:
   - `borrowHourlyRate` and `borrowPool` live on `opportunity["sell"]` (`Leg`), not at the root of `Opportunity`.
   - `Depth` objects from `get_books()` carry `recvTs` (ms) and optional `ts` (ms) — there is no `updatedAt` field.
   - `Leg.multiplier` (default `1`) divides venue price into canonical coins; `Leg.contractSize` (default `1`) multiplies `qty` into base units.

---

## REST Endpoint Coverage (All 27 Routes)

All methods are available on both `CountroomClient` and `AsyncCountroomClient`.

| Category | Method | Route |
|---|---|---|
| **Public** | `get_status()` | `GET /api/v1/status` *(ETag)* |
| **Public** | `get_venues()` | `GET /api/v1/venues` *(ETag)* |
| **Public** | `get_preview()` | `GET /api/v1/preview` *(ETag)* |
| **Spreads** | `get_rows(base=, venue=, market=, unusual=, limit=)` | `GET /api/v1/rows` |
| **Spreads** | `get_rows_summary()` | `GET /api/v1/rows/summary` *(ETag)* |
| **Spreads** | `get_opportunity(buy, sell)` | `GET /api/v1/opportunity` |
| **Spreads** | `get_opportunities(base)` | `GET /api/v1/opportunities?base=` *(ETag)* |
| **Funding & Borrow** | `get_funding(base=, spot=, since=)` | `GET /api/v1/funding` *(ETag)* |
| **Funding & Borrow** | `get_funding_stats(window="7d", *, days=, venue=, base=)` | `GET /api/v1/funding/stats` *(History 1/s; `1d`–`30d`)* |
| **Funding & Borrow** | `get_funding_history(key, from_ts=, to_ts=, *, venue=, symbol=)` | `GET /api/v1/funding/history` *(History 1/s, Unix s)* |
| **Funding & Borrow** | `get_borrow(asset, venue=)` | `GET /api/v1/borrow` |
| **Funding & Borrow** | `get_borrow_summary()` | `GET /api/v1/borrow/summary` |
| **Books & Markets** | `get_books(buy, sell)` | `GET /api/v1/books` |
| **Books & Markets** | `get_quotes(bases=, all_markets=False)` | `GET /api/v1/quotes` *(ETag)* |
| **Books & Markets** | `get_legs(base=, *, keys=)` | `GET /api/v1/legs` *(`?base=` or 1–20 `?keys=`)* |
| **Books & Markets** | `get_instrument(key)` | `GET /api/v1/instrument` |
| **Books & Markets** | `search_instruments(q, venue=, market=, limit=)` | `GET /api/v1/instruments/search` |
| **Books & Markets** | `get_assets(base=)` | `GET /api/v1/assets` *(ETag)* |
| **Networks & Risk** | `get_networks(asset)` | `GET /api/v1/networks` |
| **Networks & Risk** | `get_networks_summary()` | `GET /api/v1/networks/summary` |
| **Networks & Risk** | `get_depegs(kind=, place=, asset=)` | `GET /api/v1/depegs` |
| **Networks & Risk** | `get_sessions()` | `GET /api/v1/sessions` |
| **Networks & Risk** | `get_index(asset)` | `GET /api/v1/index` |
| **Networks & Risk** | `get_index_perps()` | `GET /api/v1/index/perps` |
| **Networks & Risk** | `get_dex(asset)` | `GET /api/v1/dex` |
| **History** | `get_spread_chart(buy, sell, from_ts=, to_ts=, step=)` | `GET /api/v1/chart/spread` *(History 1/s, Unix s)* |
| **History** | `get_asset_chart(base, window="7d")` | `GET /api/v1/chart/asset` *(History 1/s)* |

---

## Exception Hierarchy

- `CountroomError` — base error (includes `status_code`, `reason`, `response_text`; safely handles both JSON and `text/plain` responses).
  - `CountroomAuthError` — HTTP `401` / `402` (`signin`, `api_key`, `key_revoked`, `key_expired`, `api_subscription`).
  - `CountroomScopeError` — HTTP `403` (`key_scope`).
  - `CountroomRateLimitError` — HTTP `429` (`key_rate`, `key_history_rate`, `rotate_rate`), carries `retry_after`.
  - `CountroomQuotaError` — HTTP `429` (`daily_quota`, `key_ip_limit`); never retried.
  - `CountroomStreamFatalError` — `/api/v2/ws` close `4001` or `4009`; halts reconnect immediately.

---

## Examples & Development

See [`examples/`](examples/) for runnable scripts:

- [`examples/01_public_venues_fees.py`](examples/01_public_venues_fees.py) — zero-key live venue catalog & verified fees
- [`examples/02_public_preview_spreads.py`](examples/02_public_preview_spreads.py) — zero-key 9-row masked spread preview
- [`examples/03_live_ws_spreads_bot.py`](examples/03_live_ws_spreads_bot.py) — stateful `/api/v2/ws` arbitrage stream
- [`examples/04_funding_carry_scanner.py`](examples/04_funding_carry_scanner.py) — incremental `/api/v1/funding?spot=shared&since=` scanner

Run the test suite locally:

```bash
pip install -e ".[dev]"
pytest
```

## Links

- API Access & Pricing: https://countroom.org/api
- Hosted Remote MCP Server: https://countroom.org/mcp
- Open-source stdio MCP Server (`@countroom/mcp-server`): https://github.com/ace-counts/countroom-mcp
- OpenAPI 3.1 Specification: https://countroom.org/openapi.json
- LLM / Agent Integration Guide: https://countroom.org/llms-api.txt
- Source Repository: https://github.com/ace-counts/countroom-python

## License

MIT — see [LICENSE](LICENSE).
