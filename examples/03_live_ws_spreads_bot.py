"""Live WebSocket v2 bot example: stream clean crypto arbitrage spreads.

Requires:
    export COUNTROOM_API_KEY="cr_live_..."

Run:
    python examples/03_live_ws_spreads_bot.py
"""

from __future__ import annotations

import asyncio
import sys

from countroom import (
    CountroomAuthError,
    CountroomStream,
    CountroomStreamFatalError,
    is_clean_opportunity,
    parse_decimal,
)


async def main() -> None:
    stream = CountroomStream(
        limit=200,
        group=False,
        filters={
            "kinds": [
                "spot-spot",
                "spot-perp",
                "perp-spot",
                "perp-perp",
                "spot-margin",
                "perp-margin",
                "cfd",
            ],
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
                clean = [
                    row for row in event.rows.values() if is_clean_opportunity(row)
                ]
                # Rank cleanly by netPct (skipping rows whose fees/net are unknown/null).
                ranked = sorted(
                    (r for r in clean if r.get("netPct") is not None),
                    key=lambda r: r["netPct"],
                    reverse=True,
                )

                print(
                    f"[{event.kind} seq={event.seq}] total={event.total} "
                    f"matching={event.matching} clean={len(clean)}"
                )
                for row in ranked[:5]:
                    buy = row["buy"]
                    sell = row["sell"]
                    buy_px = parse_decimal(buy.get("price"))
                    sell_px = parse_decimal(sell.get("price"))
                    buy_qty = parse_decimal(buy.get("qty"))
                    sell_qty = parse_decimal(sell.get("qty"))
                    print(
                        f"  {row['base']:<8} {row['kind']:<11} "
                        f"buy {buy['venue']}:{buy['market']}@{buy_px} (qty={buy_qty}) -> "
                        f"sell {sell['venue']}:{sell['market']}@{sell_px} (qty={sell_qty}) | "
                        f"net={row['netPct']:+.3f}% top=${row['topNotional']:,.0f}"
                    )
    except CountroomAuthError as exc:
        print(f"Authentication error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    except CountroomStreamFatalError as exc:
        # 4001 (revoked/expired/daily_quota) or 4009 (evicted by 3rd socket): do NOT loop.
        print(f"Fatal WebSocket close ({exc.code}): {exc.close_reason}", file=sys.stderr)
        raise SystemExit(2) from exc


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
