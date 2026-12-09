"""Data-safety helpers enforcing Countroom's hard data invariants.

Invariants:
1. Exact venue decimal strings (price, qty, closePrice, mark, borrowHourlyRate,
   borrowPool, depth levels, etc.) must be parsed with `Decimal`, never `float`.
2. Unknown/missing values serialize as `null` or `""` — NEVER coerce them to `0`.
3. Always filter opportunities against `BLOCKING_FLAGS` and `identity.verdict != "different"`.
"""

from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
import math
from typing import Any

BLOCKING_FLAGS: frozenset[str] = frozenset(
    {
        "stale",
        "transfer_blocked",
        "coin_mismatch",
        "index_gap",
        "verify_asset",
        "persistent_gap",
        "underlying_closed",
        "rfq",
    }
)


def parse_decimal(value: Any) -> Decimal | None:
    """Parse an exact venue decimal string (or number) into `Decimal`.

    Preserves `None` strictly: `None`, empty strings `""`, whitespace-only
    strings, and non-finite values return `None` — NEVER `Decimal("0")`.
    Explicit zero strings such as `"0"` or `"0.00"` return `Decimal("0")` /
    `Decimal("0.00")`.

    Raises:
        ValueError: If `value` is a `bool` or a non-numeric string.
        TypeError: If `value` has an unsupported type.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"Boolean value is not a valid decimal: {value!r}")
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            parsed = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid decimal string: {value!r}") from exc
        return parsed if parsed.is_finite() else None
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return Decimal(str(value))
    raise TypeError(f"Unsupported type for parse_decimal: {type(value).__name__}")


def is_clean_opportunity(row: Mapping[str, Any]) -> bool:
    """Return `True` if an opportunity has no blocking flags and is not a coin mismatch.

    Checks:
    - None of `row.get("flags")` are in `BLOCKING_FLAGS`.
    - `row.get("identity", {}).get("verdict")` is not `"different"`.
    """
    flags = row.get("flags")
    if flags:
        for flag in flags:
            if flag in BLOCKING_FLAGS:
                return False

    identity = row.get("identity")
    if isinstance(identity, Mapping) and identity.get("verdict") == "different":
        return False

    return True
