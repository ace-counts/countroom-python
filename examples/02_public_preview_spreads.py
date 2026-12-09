"""Public example (no API key required): inspect live 9-row masked spread preview.

Run:
    python examples/02_public_preview_spreads.py
"""

from __future__ import annotations

from countroom import CountroomClient


def _fmt_pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value:+.3f}%"


def main() -> None:
    # Public routes work without COUNTROOM_API_KEY; ETag / 304 caching is enabled automatically.
    with CountroomClient(api_key="") as client:
        preview = client.get_preview()

    rows = preview.get("rows", [])
    print(f"Live tracked opportunities: {preview.get('total', 0)} (showing top {len(rows)} masked preview rows)")
    print(
        f"{'KIND':<13} {'BUY LEG':<22} {'SELL LEG':<22} "
        f"{'ENTRY':>9} {'FEES':>9} {'NET':>9} {'TOP USD':>11}"
    )
    print("-" * 101)

    for row in rows:
        buy = f"{row['buy']['venue']}:{row['buy']['market']}"
        sell = f"{row['sell']['venue']}:{row['sell']['market']}"
        top_usd = row.get("topNotional")
        top_str = "n/a" if top_usd is None else f"${top_usd:,.0f}"
        print(
            f"{row['kind']:<13} {buy:<22} {sell:<22} "
            f"{_fmt_pct(row.get('entryPct')):>9} "
            f"{_fmt_pct(row.get('feesPct')):>9} "
            f"{_fmt_pct(row.get('netPct')):>9} "
            f"{top_str:>11}"
        )


if __name__ == "__main__":
    main()
