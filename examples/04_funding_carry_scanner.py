"""Incremental funding carry scanner using `/api/v1/funding?spot=shared&since=` + ETag.

Requires:
    export COUNTROOM_API_KEY="cr_live_..."

Run:
    python examples/04_funding_carry_scanner.py
"""

from __future__ import annotations

import sys
import time
from typing import Any

from countroom import (
    CountroomAuthError,
    CountroomClient,
    CountroomQuotaError,
    CountroomRateLimitError,
    parse_decimal,
)


def _apply_funding_reply(
    state: dict[str, dict[str, Any]],
    reply: dict[str, Any],
) -> int | None:
    """Apply either a full shared funding snapshot or an incremental `since` delta.

    Per Countroom API contract: check whether `"since"` is present in the reply
    before reading `"gone"`. If the requested version aged past ~5 builds (~10s),
    the server returns a full shared snapshot instead of an incremental diff.
    """
    rows = reply.get("rows") or reply.get("perps") or []
    if "since" in reply:
        for gone_id in reply.get("gone") or ():
            state.pop(str(gone_id), None)
        for row in rows:
            key = row.get("key") or row.get("id")
            if key is not None:
                state[str(key)] = row
    else:
        state.clear()
        for row in rows:
            key = row.get("key") or row.get("id")
            if key is not None:
                state[str(key)] = row

    version = reply.get("version")
    return int(version) if version is not None else None


def main(poll_seconds: float = 2.0, iterations: int = 5) -> None:
    funding_state: dict[str, dict[str, Any]] = {}
    since: int | None = None

    with CountroomClient() as client:
        for step in range(1, iterations + 1):
            try:
                reply = client.get_funding(spot="shared", since=since)
            except CountroomQuotaError as exc:
                # daily_quota or key_ip_limit — halt immediately; do not retry.
                print(f"Hard quota limit reached ({exc.reason}): {exc}", file=sys.stderr)
                raise SystemExit(2) from exc
            except CountroomAuthError as exc:
                print(f"Authentication error: {exc}", file=sys.stderr)
                raise SystemExit(1) from exc
            except CountroomRateLimitError as exc:
                print(f"Rate limited after retries (retry_after={exc.retry_after}s): {exc}", file=sys.stderr)
                time.sleep(exc.retry_after or 1.0)
                continue

            mode = "delta" if "since" in reply else "snapshot"
            since = _apply_funding_reply(funding_state, reply)

            ranked = sorted(
                (r for r in funding_state.values() if r.get("fundingRate") is not None),
                key=lambda r: abs(float(r["fundingRate"])),
                reverse=True,
            )
            print(f"[poll {step}/{iterations}] mode={mode} version={since} tracked={len(funding_state)}")
            for row in ranked[:5]:
                rate = parse_decimal(row.get("fundingRate"))
                mark = parse_decimal(row.get("mark"))
                print(
                    f"  {row.get('base', '?'):<8} {row.get('venue', '?')}:{row.get('symbol', '?'):<18} "
                    f"rate={rate} mark={mark}"
                )

            if step < iterations:
                time.sleep(poll_seconds)


if __name__ == "__main__":
    main()
