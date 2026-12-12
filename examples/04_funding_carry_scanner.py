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


def _row_key(row: dict[str, Any]) -> str | None:
    if row.get("k"):
        return str(row["k"])
    if row.get("key"):
        return str(row["key"])
    if row.get("id"):
        return str(row["id"])
    venue = row.get("venue")
    symbol = row.get("symbol")
    if venue and symbol:
        return f"{venue}:{symbol}"
    return None


def _apply_funding_reply(
    state: dict[str, dict[str, Any]],
    reply: dict[str, Any],
) -> int | None:
    """Apply either a full shared funding snapshot or an incremental `since` delta.

    Per Countroom API contract:
    - Check whether `"since"` is present in the reply before reading `"gone"`.
    - In delta mode (`"since"` present), each item in `rows` has the shape
      `{"k": "venue:symbol", "set": {...}, "unset": [...], "spotList": i}` —
      merge `set` into the existing row instead of replacing it.
    - If the requested version aged past ~5 builds (~10s), the server returns
      a full shared snapshot instead of an incremental diff.
    """
    rows = reply.get("rows") or []
    if "since" in reply:
        for gone_id in reply.get("gone") or ():
            state.pop(str(gone_id), None)
        for patch in rows:
            if not isinstance(patch, dict):
                continue
            key = _row_key(patch)
            if key is None:
                continue
            if "set" in patch or "unset" in patch or "spotList" in patch:
                existing = state.setdefault(key, {})
                if isinstance(patch.get("set"), dict):
                    existing.update(patch["set"])
                for field in patch.get("unset") or ():
                    existing.pop(str(field), None)
                if "spotList" in patch:
                    existing["spotList"] = patch["spotList"]
            else:
                state[key] = dict(patch)
    else:
        state.clear()
        for row in rows:
            if not isinstance(row, dict):
                continue
            key = _row_key(row)
            if key is not None:
                state[key] = dict(row)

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
                (r for r in funding_state.values() if r.get("rate") is not None),
                key=lambda r: abs(float(r["rate"])),
                reverse=True,
            )
            print(f"[poll {step}/{iterations}] mode={mode} version={since} tracked={len(funding_state)}")
            for row in ranked[:5]:
                rate = parse_decimal(row.get("rate"))
                mark = parse_decimal(row.get("mark"))
                apr = row.get("aprPct")
                apr_str = "n/a" if apr is None else f"{apr:+.2f}%"
                print(
                    f"  {row.get('base', '?'):<8} {row.get('venue', '?')}:{row.get('symbol', '?'):<18} "
                    f"rate={rate} apr={apr_str} mark={mark}"
                )

            if step < iterations:
                time.sleep(poll_seconds)


if __name__ == "__main__":
    main()
