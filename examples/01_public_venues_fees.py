"""Public example (no API key required): list live venues & verified default fees.

Run:
    python examples/01_public_venues_fees.py
"""

from __future__ import annotations

from countroom import CountroomClient, parse_decimal


def _fmt_bps(fee_fraction: object) -> str:
    dec = parse_decimal(fee_fraction)
    if dec is None:
        return "unknown"
    bps = dec * 10_000
    return f"{bps:.2f} bps"


def main() -> None:
    # Public routes work without COUNTROOM_API_KEY.
    with CountroomClient(api_key="") as client:
        catalog = client.get_venues()

    venues = catalog.get("venues", [])
    checked_at = catalog.get("feesCheckedAt") or "n/a"
    print(f"Countroom connected venues: {catalog.get('count', len(venues))} (fees checked: {checked_at})")
    print(f"{'VENUE':<18} {'MARKET':<7} {'LIVE':<6} {'INSTRUMENTS':>11} {'MAKER':>12} {'TAKER':>12}")
    print("-" * 72)

    for venue in venues:
        venue_id = venue["venue"]
        for m in venue.get("markets", []):
            live_str = "yes" if m.get("live") else "no"
            print(
                f"{venue_id:<18} {m['market']:<7} {live_str:<6} "
                f"{m.get('instruments', 0):>11} "
                f"{_fmt_bps(m.get('makerFee')):>12} "
                f"{_fmt_bps(m.get('takerFee')):>12}"
            )


if __name__ == "__main__":
    main()
