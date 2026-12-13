"""Synchronous and asynchronous REST clients for the Countroom API."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Mapping, Sequence
import copy
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import os
import threading
import time
from typing import Any, Callable, Literal

import httpx

from .exceptions import (
    CountroomAuthError,
    CountroomError,
    CountroomQuotaError,
    CountroomRateLimitError,
    CountroomScopeError,
)

DEFAULT_BASE_URL = "https://countroom.org"
DEFAULT_TIMEOUT = 15.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_ETAG_CACHE_SIZE = 256
SDK_USER_AGENT = "countroom-python/0.1.1"

_RETRYABLE_429_REASONS = frozenset({"key_rate", "key_history_rate"})
_QUOTA_429_REASONS = frozenset({"daily_quota", "key_ip_limit"})

OpportunityKind = Literal[
    "spot-spot",
    "spot-perp",
    "perp-spot",
    "perp-perp",
    "spot-margin",
    "perp-margin",
    "cfd",
]

_CacheKey = tuple[str, tuple[tuple[str, str], ...]]


def _resolve_api_key(api_key: str | None) -> str | None:
    """Resolve an optional API key from argument or `COUNTROOM_API_KEY`.

    Passing `api_key=""` explicitly forces unauthenticated (public) mode even
    when `COUNTROOM_API_KEY` is present in the environment.
    """
    if api_key is None:
        env_key = os.getenv("COUNTROOM_API_KEY")
        if env_key is None:
            return None
        cleaned = env_key.strip()
        return cleaned or None
    cleaned = api_key.strip()
    return cleaned or None


def _join_csv(value: str | Sequence[str] | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned or None
    items = [str(item).strip() for item in value if str(item).strip()]
    return ",".join(items) if items else None


def _opt_str(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _opt_upper(value: str | None) -> str | None:
    cleaned = _opt_str(value)
    return cleaned.upper() if cleaned is not None else None


def _opt_lower(value: str | None) -> str | None:
    cleaned = _opt_str(value)
    return cleaned.lower() if cleaned is not None else None


def _opt_rows_market(value: str | None) -> str | None:
    cleaned = _opt_str(value)
    if cleaned is None:
        return None
    parts = cleaned.split(":", 2)
    if len(parts) == 3:
        return f"{parts[0].strip().lower()}:{parts[1].strip().lower()}:{parts[2].strip()}"
    return cleaned.lower()


def _join_upper_csv(value: str | Sequence[str] | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        items = [part.strip().upper() for part in value.split(",") if part.strip()]
    else:
        items = [
            part.strip().upper()
            for item in value
            for part in str(item).split(",")
            if part.strip()
        ]
    return ",".join(items) if items else None


def _is_json_content_type(content_type: str | None) -> bool:
    if not content_type:
        return False
    media_type = content_type.split(";", 1)[0].strip().lower()
    return media_type == "application/json" or media_type.endswith("+json")


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    text = header_value.strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        try:
            dt = parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delta)
    if not math.isfinite(seconds):
        return None
    return max(0.0, seconds)


def _parse_error_body(response: httpx.Response) -> tuple[str, str | None, str]:
    raw_text = response.text.strip()
    if _is_json_content_type(response.headers.get("content-type")):
        try:
            data = response.json()
        except ValueError:
            data = None
        if isinstance(data, Mapping):
            msg = str(
                data.get("error")
                or data.get("message")
                or raw_text
                or f"HTTP {response.status_code}"
            )
            raw_reason = data.get("reason")
            reason = str(raw_reason) if raw_reason is not None else None
            return msg, reason, raw_text
    message = raw_text or f"HTTP {response.status_code}"
    return message, None, raw_text


def _build_error(response: httpx.Response) -> CountroomError:
    status = response.status_code
    message, reason, raw_text = _parse_error_body(response)

    if status in (401, 402):
        return CountroomAuthError(
            message,
            status_code=status,
            reason=reason,
            response_text=raw_text,
        )
    if status == 403:
        return CountroomScopeError(
            message,
            status_code=status,
            reason=reason,
            response_text=raw_text,
        )
    if status == 429:
        if reason in _QUOTA_429_REASONS:
            return CountroomQuotaError(
                message,
                status_code=429,
                reason=reason,
                response_text=raw_text,
            )
        retry_after = _parse_retry_after(response.headers.get("retry-after"))
        return CountroomRateLimitError(
            message,
            status_code=429,
            reason=reason,
            retry_after=retry_after,
            response_text=raw_text,
        )
    return CountroomError(
        message,
        status_code=status,
        reason=reason,
        response_text=raw_text,
    )


class _ETagCache:
    """Thread-safe bounded LRU cache for `(ETag, decoded JSON payload)` pairs."""

    def __init__(self, max_size: int = DEFAULT_ETAG_CACHE_SIZE) -> None:
        self._max_size = max(1, max_size)
        self._lock = threading.Lock()
        self._entries: OrderedDict[_CacheKey, tuple[str, Any]] = OrderedDict()

    def get(self, key: _CacheKey) -> tuple[str, Any] | None:
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                self._entries.move_to_end(key)
            return entry

    def set(self, key: _CacheKey, etag: str, payload: Any) -> None:
        snapshot = copy.deepcopy(payload)
        with self._lock:
            self._entries[key] = (etag, snapshot)
            self._entries.move_to_end(key)
            while len(self._entries) > self._max_size:
                self._entries.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


class _BaseCountroomClient:
    """Shared request preparation, ETag cache, and error mapping logic."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = DEFAULT_BASE_URL,
        max_retries: int = DEFAULT_MAX_RETRIES,
        enable_etag_cache: bool = True,
        etag_cache_size: int = DEFAULT_ETAG_CACHE_SIZE,
        user_agent: str | None = None,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        self._api_key = _resolve_api_key(api_key)
        self._base_url = base_url.rstrip("/")
        self._max_retries = max_retries
        self._enable_etag_cache = enable_etag_cache
        self._cache = _ETagCache(max_size=etag_cache_size)
        self._user_agent = user_agent or SDK_USER_AGENT

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"base_url={self._base_url!r}, "
            f"authenticated={self._api_key is not None})"
        )

    @property
    def base_url(self) -> str:
        return self._base_url

    @property
    def is_authenticated(self) -> bool:
        return self._api_key is not None

    def clear_cache(self) -> None:
        """Clear the in-memory ETag / `If-None-Match` response cache."""
        self._cache.clear()

    def _prepare_request(
        self,
        path: str,
        params: Mapping[str, Any] | None = None,
    ) -> tuple[dict[str, str], _CacheKey, tuple[str, Any] | None, dict[str, str]]:
        clean_params: dict[str, str] = {}
        if params:
            for key, value in params.items():
                if value is not None:
                    clean_params[key] = str(value)

        cache_key: _CacheKey = (path, tuple(sorted(clean_params.items())))
        cached = self._cache.get(cache_key) if self._enable_etag_cache else None

        headers: dict[str, str] = {
            "Accept": "application/json",
            "User-Agent": self._user_agent,
        }
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        if cached is not None:
            headers["If-None-Match"] = cached[0]

        return clean_params, cache_key, cached, headers

    def _process_response(
        self,
        response: httpx.Response,
        cache_key: _CacheKey,
        cached: tuple[str, Any] | None,
        attempt: int,
    ) -> tuple[Any | None, float | None]:
        """Process an HTTP response.

        Returns `(payload, None)` on success, `(None, retry_delay)` when a
        retryable 429 should be retried, or raises a `CountroomError` subclass.
        """
        if response.status_code == 304:
            if cached is None:
                raise CountroomError(
                    "Received 304 Not Modified without a cached payload",
                    status_code=304,
                )
            return copy.deepcopy(cached[1]), None

        if response.status_code == 200:
            if not _is_json_content_type(response.headers.get("content-type")):
                raise CountroomError(
                    f"Expected JSON response, got {response.headers.get('content-type')!r}",
                    status_code=200,
                    response_text=response.text[:500],
                )
            try:
                payload = response.json()
            except ValueError as exc:
                raise CountroomError(
                    f"Failed to decode JSON response: {exc}",
                    status_code=200,
                    response_text=response.text[:500],
                ) from exc
            if self._enable_etag_cache:
                etag = response.headers.get("etag")
                if etag:
                    self._cache.set(cache_key, etag, payload)
            return payload, None

        err = _build_error(response)
        if (
            isinstance(err, CountroomRateLimitError)
            and err.reason in _RETRYABLE_429_REASONS
            and attempt < self._max_retries
        ):
            delay = err.retry_after if err.retry_after is not None else 1.0
            return None, delay
        raise err


def _require_non_empty(name: str, value: str) -> str:
    cleaned = value.strip() if isinstance(value, str) else ""
    if not cleaned:
        raise ValueError(f"{name!r} must be a non-empty string")
    return cleaned


_VALID_FUNDING_WINDOWS = frozenset({"1d", "3d", "7d", "14d", "30d"})
_VALID_FUNDING_DAYS = {1: "1d", 3: "3d", 7: "7d", 14: "14d", 30: "30d"}
_MAX_LEG_KEYS = 20


def _resolve_funding_window(
    window: str | int | None,
    days: int | None,
) -> str:
    if window is not None:
        if isinstance(window, int) and not isinstance(window, bool):
            resolved = _VALID_FUNDING_DAYS.get(window)
            if resolved is None:
                raise ValueError(
                    f"days/window must be one of 1, 3, 7, 14, 30 (got {window!r})"
                )
            return resolved
        cleaned = str(window).strip().lower()
        if cleaned not in _VALID_FUNDING_WINDOWS:
            raise ValueError(
                f"window must be one of '1d', '3d', '7d', '14d', '30d' (got {window!r})"
            )
        return cleaned
    if days is not None:
        if isinstance(days, bool) or days not in _VALID_FUNDING_DAYS:
            raise ValueError(
                f"days must be one of 1, 3, 7, 14, 30 (got {days!r})"
            )
        return _VALID_FUNDING_DAYS[days]
    return "7d"


def _resolve_funding_history_key(
    key: str | None,
    venue: str | None,
    symbol: str | None,
) -> str:
    if key is not None:
        return _require_non_empty("key", key)
    if venue is not None and symbol is not None:
        v = _require_non_empty("venue", venue).lower()
        s = _require_non_empty("symbol", symbol)
        return f"{v}:perp:{s}"
    raise ValueError(
        "Provide 'key' (e.g. 'binance:perp:BTCUSDT') or both 'venue' and 'symbol'"
    )


def _resolve_legs_params(
    base: str | None,
    keys: str | Sequence[str] | None,
) -> dict[str, str]:
    if base is not None and keys is not None:
        raise ValueError("Pass either 'base' or 'keys', not both")
    if keys is not None:
        joined = _join_csv(keys)
        if not joined:
            raise ValueError("'keys' must contain 1 to 20 instrument keys")
        count = len(joined.split(","))
        if count > _MAX_LEG_KEYS:
            raise ValueError(
                f"'keys' accepts at most {_MAX_LEG_KEYS} instrument keys (got {count})"
            )
        return {"keys": joined}
    if base is not None:
        return {"base": _require_non_empty("base", base).upper()}
    raise ValueError("Either 'base' or 'keys' must be provided")


class CountroomClient(_BaseCountroomClient):
    """Synchronous REST client for the Countroom Market Data & Arbitrage API.

    Public endpoints (`get_status`, `get_venues`, `get_preview`) work with no
    API key. Private endpoints require an API key via `api_key` or the
    `COUNTROOM_API_KEY` environment variable (sent in `Authorization: Bearer`,
    never in URL query parameters).
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float | httpx.Timeout = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        enable_etag_cache: bool = True,
        etag_cache_size: int = DEFAULT_ETAG_CACHE_SIZE,
        transport: httpx.BaseTransport | None = None,
        http_client: httpx.Client | None = None,
        user_agent: str | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(
            api_key=api_key,
            base_url=base_url,
            max_retries=max_retries,
            enable_etag_cache=enable_etag_cache,
            etag_cache_size=etag_cache_size,
            user_agent=user_agent,
        )
        self._sleep = sleep_fn
        if http_client is not None:
            self._client = http_client
            self._owns_client = False
        else:
            self._client = httpx.Client(
                base_url=self._base_url,
                timeout=timeout,
                transport=transport,
                follow_redirects=False,
            )
            self._owns_client = True

    def close(self) -> None:
        """Close the underlying `httpx.Client` if owned by this instance."""
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> CountroomClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _get(
        self,
        path: str,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        attempt = 0
        while True:
            clean_params, cache_key, cached, headers = self._prepare_request(path, params)
            response = self._client.get(path, params=clean_params or None, headers=headers)
            payload, retry_delay = self._process_response(
                response, cache_key, cached, attempt
            )
            if retry_delay is None:
                return payload
            attempt += 1
            if retry_delay > 0:
                self._sleep(retry_delay)

    # ── Public (no API key required) ──────────────────────────────────────────

    def get_status(self) -> dict[str, Any]:
        """GET `/api/v1/status` — live feed summary & server clock (ETag / 304)."""
        return self._get("/api/v1/status")

    def get_venues(self) -> dict[str, Any]:
        """GET `/api/v1/venues` — venue catalog, active markets, liveness & verified default fees."""
        return self._get("/api/v1/venues")

    def get_preview(self) -> dict[str, Any]:
        """GET `/api/v1/preview` — 9-row live masked top spread preview (3s cache, ETag / 304)."""
        return self._get("/api/v1/preview")

    # ── Spreads ───────────────────────────────────────────────────────────────

    def get_rows(
        self,
        base: str | None = None,
        venue: str | None = None,
        market: str | None = None,
        unusual: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/rows` — filtered slice of live arbitrage opportunities (limit <= 500)."""
        return self._get(
            "/api/v1/rows",
            {
                "base": _opt_upper(base),
                "venue": _opt_lower(venue),
                "market": _opt_rows_market(market),
                "unusual": unusual,
                "limit": limit,
            },
        )

    def get_rows_summary(self) -> dict[str, Any]:
        """GET `/api/v1/rows/summary` — per-asset spread count, best entry %, active venues (ETag)."""
        return self._get("/api/v1/rows/summary")

    def get_opportunity(self, buy: str, sell: str) -> dict[str, Any]:
        """GET `/api/v1/opportunity` — single ordered buy/sell pair Opportunity."""
        return self._get(
            "/api/v1/opportunity",
            {
                "buy": _require_non_empty("buy", buy),
                "sell": _require_non_empty("sell", sell),
            },
        )

    def get_opportunities(self, base: str) -> dict[str, Any]:
        """GET `/api/v1/opportunities?base=` — all live Opportunity rows for one canonical base (ETag)."""
        return self._get(
            "/api/v1/opportunities",
            {"base": _require_non_empty("base", base).upper()},
        )

    # ── Funding & Borrow ──────────────────────────────────────────────────────

    def get_funding(
        self,
        base: str | Sequence[str] | None = None,
        spot: str | None = None,
        since: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/funding` — predicted funding rates, OI, borrow & spot carry legs (ETag)."""
        return self._get(
            "/api/v1/funding",
            {"base": _join_upper_csv(base), "spot": _opt_lower(spot), "since": since},
        )

    def get_funding_stats(
        self,
        window: str | int | None = None,
        *,
        days: int | None = None,
        venue: str | None = None,
        base: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/funding/stats` — historical funding mean, median & threshold hits (History 1/s).

        Accepts `window` (`"1d"`, `"3d"`, `"7d"`, `"14d"`, `"30d"`) or `days`
        (`1`, `3`, `7`, `14`, `30`); defaults to `"7d"`.
        """
        resolved_window = _resolve_funding_window(window, days)
        return self._get(
            "/api/v1/funding/stats",
            {
                "window": resolved_window,
                "venue": _opt_lower(venue),
                "base": _opt_upper(base),
            },
        )

    def get_funding_history(
        self,
        key: str | None = None,
        from_ts: int | None = None,
        to_ts: int | None = None,
        *,
        venue: str | None = None,
        symbol: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/funding/history` — settled perpetual funding payments (History 1/s).

        Pass `key` (`"<venue>:perp:<symbol>"`, e.g. `"binance:perp:BTCUSDT"`)
        or keyword arguments `venue` and `symbol` (composed into `<venue>:perp:<symbol>`).
        Note: `from_ts` and `to_ts` are Unix SECONDS (not milliseconds).
        """
        resolved_key = _resolve_funding_history_key(key, venue, symbol)
        return self._get(
            "/api/v1/funding/history",
            {
                "key": resolved_key,
                "from": from_ts,
                "to": to_ts,
            },
        )

    def get_borrow(
        self,
        asset: str,
        venue: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/borrow` — live spot-margin hourly borrow rates & pool availability."""
        return self._get(
            "/api/v1/borrow",
            {
                "asset": _require_non_empty("asset", asset).upper(),
                "venue": _opt_lower(venue),
            },
        )

    def get_borrow_summary(self) -> dict[str, Any]:
        """GET `/api/v1/borrow/summary` — compact per-venue borrow catalog summary."""
        return self._get("/api/v1/borrow/summary")

    # ── Books & Markets ───────────────────────────────────────────────────────

    def get_books(self, buy: str, sell: str) -> dict[str, Any]:
        """GET `/api/v1/books` — live L2 order books for a buy/sell pair (Depth uses `recvTs` ms)."""
        return self._get(
            "/api/v1/books",
            {
                "buy": _require_non_empty("buy", buy),
                "sell": _require_non_empty("sell", sell),
            },
        )

    def get_quotes(
        self,
        bases: str | Sequence[str] | None = None,
        all_markets: bool = False,
    ) -> dict[str, Any]:
        """GET `/api/v1/quotes` — top-of-book quotes across venues (ETag / 304)."""
        return self._get(
            "/api/v1/quotes",
            {
                "bases": _join_upper_csv(bases),
                "all": "1" if all_markets else None,
            },
        )

    def get_legs(
        self,
        base: str | None = None,
        *,
        keys: str | Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/legs` — raw engine LegQuote state for 1–20 `keys` or one canonical `base`."""
        return self._get("/api/v1/legs", _resolve_legs_params(base, keys))

    def get_instrument(self, key: str) -> dict[str, Any]:
        """GET `/api/v1/instrument` — full instrument metadata for one `venue:market:symbol` key."""
        return self._get("/api/v1/instrument", {"key": _require_non_empty("key", key)})

    def search_instruments(
        self,
        q: str,
        venue: str | None = None,
        market: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/instruments/search` — search listed instruments by ticker, symbol, or venue."""
        return self._get(
            "/api/v1/instruments/search",
            {
                "q": _require_non_empty("q", q),
                "venue": _opt_lower(venue),
                "market": _opt_lower(market),
                "limit": limit,
            },
        )

    def get_assets(self, base: str | Sequence[str] | None = None) -> dict[str, Any]:
        """GET `/api/v1/assets` — asset market caps, names, chains & identity metadata (ETag / 304)."""
        return self._get("/api/v1/assets", {"base": _join_upper_csv(base)})

    # ── Networks & Risk ───────────────────────────────────────────────────────

    def get_networks(self, asset: str) -> dict[str, Any]:
        """GET `/api/v1/networks` — per-venue deposit/withdrawal chains, fees & contract addresses."""
        return self._get(
            "/api/v1/networks",
            {"asset": _require_non_empty("asset", asset).upper()},
        )

    def get_networks_summary(self) -> dict[str, Any]:
        """GET `/api/v1/networks/summary` — compact transfer network coverage summary."""
        return self._get("/api/v1/networks/summary")

    def get_depegs(
        self,
        kind: str | None = None,
        place: str | None = None,
        asset: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/depegs` — live stablecoin and pegged-asset depeg tracker."""
        return self._get(
            "/api/v1/depegs",
            {
                "kind": _opt_lower(kind),
                "place": _opt_str(place),
                "asset": _opt_str(asset),
            },
        )

    def get_sessions(self) -> dict[str, Any]:
        """GET `/api/v1/sessions` — underlying market session status for stock/ETF/FX/commodity perps & CFDs."""
        return self._get("/api/v1/sessions")

    def get_index(self, asset: str) -> dict[str, Any]:
        """GET `/api/v1/index` — perpetual index price constituent exchanges and weights for an asset."""
        return self._get(
            "/api/v1/index",
            {"asset": _require_non_empty("asset", asset).upper()},
        )

    def get_index_perps(self, base: str | None = None) -> dict[str, Any]:
        """GET `/api/v1/index/perps` — all perpetuals with tracked index compositions across venues."""
        norm_base = _opt_upper(base)
        return self._get(
            "/api/v1/index/perps",
            {"base": norm_base} if norm_base is not None else None,
        )

    def get_dex(self, asset: str) -> dict[str, Any]:
        """GET `/api/v1/dex` — DEX aggregator / pool token quotes and liquidity for an asset."""
        return self._get(
            "/api/v1/dex",
            {"asset": _require_non_empty("asset", asset).upper()},
        )

    # ── History ───────────────────────────────────────────────────────────────

    def get_spread_chart(
        self,
        buy: str,
        sell: str,
        from_ts: int | None = None,
        to_ts: int | None = None,
        step: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/chart/spread` — historical spread & leg price series (History 1/s).

        Note: `from_ts` and `to_ts` are Unix SECONDS (not milliseconds);
        `step` must be one of `{1, 60, 300, 1800, 3600, 86400}`.
        """
        return self._get(
            "/api/v1/chart/spread",
            {
                "buy": _require_non_empty("buy", buy),
                "sell": _require_non_empty("sell", sell),
                "from": from_ts,
                "to": to_ts,
                "step": step,
            },
        )

    def get_asset_chart(
        self,
        base: str,
        window: str | None = "7d",
    ) -> dict[str, Any]:
        """GET `/api/v1/chart/asset` — per-asset historical spread distribution (History 1/s)."""
        return self._get(
            "/api/v1/chart/asset",
            {
                "base": _require_non_empty("base", base).upper(),
                "window": _opt_lower(window),
            },
        )


class AsyncCountroomClient(_BaseCountroomClient):
    """Asynchronous REST client for the Countroom Market Data & Arbitrage API.

    Public endpoints (`get_status`, `get_venues`, `get_preview`) work with no
    API key. Private endpoints require an API key via `api_key` or the
    `COUNTROOM_API_KEY` environment variable (sent in `Authorization: Bearer`,
    never in URL query parameters).
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float | httpx.Timeout = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        enable_etag_cache: bool = True,
        etag_cache_size: int = DEFAULT_ETAG_CACHE_SIZE,
        transport: httpx.AsyncBaseTransport | None = None,
        http_client: httpx.AsyncClient | None = None,
        user_agent: str | None = None,
        sleep_fn: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        super().__init__(
            api_key=api_key,
            base_url=base_url,
            max_retries=max_retries,
            enable_etag_cache=enable_etag_cache,
            etag_cache_size=etag_cache_size,
            user_agent=user_agent,
        )
        self._sleep = sleep_fn
        if http_client is not None:
            self._client = http_client
            self._owns_client = False
        else:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=timeout,
                transport=transport,
                follow_redirects=False,
            )
            self._owns_client = True

    async def aclose(self) -> None:
        """Close the underlying `httpx.AsyncClient` if owned by this instance."""
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> AsyncCountroomClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def _get(
        self,
        path: str,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        attempt = 0
        while True:
            clean_params, cache_key, cached, headers = self._prepare_request(path, params)
            response = await self._client.get(
                path, params=clean_params or None, headers=headers
            )
            payload, retry_delay = self._process_response(
                response, cache_key, cached, attempt
            )
            if retry_delay is None:
                return payload
            attempt += 1
            if retry_delay > 0:
                await self._sleep(retry_delay)

    # ── Public (no API key required) ──────────────────────────────────────────

    async def get_status(self) -> dict[str, Any]:
        """GET `/api/v1/status` — live feed summary & server clock (ETag / 304)."""
        return await self._get("/api/v1/status")

    async def get_venues(self) -> dict[str, Any]:
        """GET `/api/v1/venues` — venue catalog, active markets, liveness & verified default fees."""
        return await self._get("/api/v1/venues")

    async def get_preview(self) -> dict[str, Any]:
        """GET `/api/v1/preview` — 9-row live masked top spread preview (3s cache, ETag / 304)."""
        return await self._get("/api/v1/preview")

    # ── Spreads ───────────────────────────────────────────────────────────────

    async def get_rows(
        self,
        base: str | None = None,
        venue: str | None = None,
        market: str | None = None,
        unusual: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/rows` — filtered slice of live arbitrage opportunities (limit <= 500)."""
        return await self._get(
            "/api/v1/rows",
            {
                "base": _opt_upper(base),
                "venue": _opt_lower(venue),
                "market": _opt_rows_market(market),
                "unusual": unusual,
                "limit": limit,
            },
        )

    async def get_rows_summary(self) -> dict[str, Any]:
        """GET `/api/v1/rows/summary` — per-asset spread count, best entry %, active venues (ETag)."""
        return await self._get("/api/v1/rows/summary")

    async def get_opportunity(self, buy: str, sell: str) -> dict[str, Any]:
        """GET `/api/v1/opportunity` — single ordered buy/sell pair Opportunity."""
        return await self._get(
            "/api/v1/opportunity",
            {
                "buy": _require_non_empty("buy", buy),
                "sell": _require_non_empty("sell", sell),
            },
        )

    async def get_opportunities(self, base: str) -> dict[str, Any]:
        """GET `/api/v1/opportunities?base=` — all live Opportunity rows for one canonical base (ETag)."""
        return await self._get(
            "/api/v1/opportunities",
            {"base": _require_non_empty("base", base).upper()},
        )

    # ── Funding & Borrow ──────────────────────────────────────────────────────

    async def get_funding(
        self,
        base: str | Sequence[str] | None = None,
        spot: str | None = None,
        since: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/funding` — predicted funding rates, OI, borrow & spot carry legs (ETag)."""
        return await self._get(
            "/api/v1/funding",
            {"base": _join_upper_csv(base), "spot": _opt_lower(spot), "since": since},
        )

    async def get_funding_stats(
        self,
        window: str | int | None = None,
        *,
        days: int | None = None,
        venue: str | None = None,
        base: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/funding/stats` — historical funding mean, median & threshold hits (History 1/s).

        Accepts `window` (`"1d"`, `"3d"`, `"7d"`, `"14d"`, `"30d"`) or `days`
        (`1`, `3`, `7`, `14`, `30`); defaults to `"7d"`.
        """
        resolved_window = _resolve_funding_window(window, days)
        return await self._get(
            "/api/v1/funding/stats",
            {
                "window": resolved_window,
                "venue": _opt_lower(venue),
                "base": _opt_upper(base),
            },
        )

    async def get_funding_history(
        self,
        key: str | None = None,
        from_ts: int | None = None,
        to_ts: int | None = None,
        *,
        venue: str | None = None,
        symbol: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/funding/history` — settled perpetual funding payments (History 1/s).

        Pass `key` (`"<venue>:perp:<symbol>"`, e.g. `"binance:perp:BTCUSDT"`)
        or keyword arguments `venue` and `symbol` (composed into `<venue>:perp:<symbol>`).
        Note: `from_ts` and `to_ts` are Unix SECONDS (not milliseconds).
        """
        resolved_key = _resolve_funding_history_key(key, venue, symbol)
        return await self._get(
            "/api/v1/funding/history",
            {
                "key": resolved_key,
                "from": from_ts,
                "to": to_ts,
            },
        )

    async def get_borrow(
        self,
        asset: str,
        venue: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/borrow` — live spot-margin hourly borrow rates & pool availability."""
        return await self._get(
            "/api/v1/borrow",
            {
                "asset": _require_non_empty("asset", asset).upper(),
                "venue": _opt_lower(venue),
            },
        )

    async def get_borrow_summary(self) -> dict[str, Any]:
        """GET `/api/v1/borrow/summary` — compact per-venue borrow catalog summary."""
        return await self._get("/api/v1/borrow/summary")

    # ── Books & Markets ───────────────────────────────────────────────────────

    async def get_books(self, buy: str, sell: str) -> dict[str, Any]:
        """GET `/api/v1/books` — live L2 order books for a buy/sell pair (Depth uses `recvTs` ms)."""
        return await self._get(
            "/api/v1/books",
            {
                "buy": _require_non_empty("buy", buy),
                "sell": _require_non_empty("sell", sell),
            },
        )

    async def get_quotes(
        self,
        bases: str | Sequence[str] | None = None,
        all_markets: bool = False,
    ) -> dict[str, Any]:
        """GET `/api/v1/quotes` — top-of-book quotes across venues (ETag / 304)."""
        return await self._get(
            "/api/v1/quotes",
            {
                "bases": _join_upper_csv(bases),
                "all": "1" if all_markets else None,
            },
        )

    async def get_legs(
        self,
        base: str | None = None,
        *,
        keys: str | Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/legs` — raw engine LegQuote state for 1–20 `keys` or one canonical `base`."""
        return await self._get("/api/v1/legs", _resolve_legs_params(base, keys))

    async def get_instrument(self, key: str) -> dict[str, Any]:
        """GET `/api/v1/instrument` — full instrument metadata for one `venue:market:symbol` key."""
        return await self._get("/api/v1/instrument", {"key": _require_non_empty("key", key)})

    async def search_instruments(
        self,
        q: str,
        venue: str | None = None,
        market: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/instruments/search` — search listed instruments by ticker, symbol, or venue."""
        return await self._get(
            "/api/v1/instruments/search",
            {
                "q": _require_non_empty("q", q),
                "venue": _opt_lower(venue),
                "market": _opt_lower(market),
                "limit": limit,
            },
        )

    async def get_assets(self, base: str | Sequence[str] | None = None) -> dict[str, Any]:
        """GET `/api/v1/assets` — asset market caps, names, chains & identity metadata (ETag / 304)."""
        return await self._get("/api/v1/assets", {"base": _join_upper_csv(base)})

    # ── Networks & Risk ───────────────────────────────────────────────────────

    async def get_networks(self, asset: str) -> dict[str, Any]:
        """GET `/api/v1/networks` — per-venue deposit/withdrawal chains, fees & contract addresses."""
        return await self._get(
            "/api/v1/networks",
            {"asset": _require_non_empty("asset", asset).upper()},
        )

    async def get_networks_summary(self) -> dict[str, Any]:
        """GET `/api/v1/networks/summary` — compact transfer network coverage summary."""
        return await self._get("/api/v1/networks/summary")

    async def get_depegs(
        self,
        kind: str | None = None,
        place: str | None = None,
        asset: str | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/depegs` — live stablecoin and pegged-asset depeg tracker."""
        return await self._get(
            "/api/v1/depegs",
            {
                "kind": _opt_lower(kind),
                "place": _opt_str(place),
                "asset": _opt_str(asset),
            },
        )

    async def get_sessions(self) -> dict[str, Any]:
        """GET `/api/v1/sessions` — underlying market session status for stock/ETF/FX/commodity perps & CFDs."""
        return await self._get("/api/v1/sessions")

    async def get_index(self, asset: str) -> dict[str, Any]:
        """GET `/api/v1/index` — perpetual index price constituent exchanges and weights for an asset."""
        return await self._get(
            "/api/v1/index",
            {"asset": _require_non_empty("asset", asset).upper()},
        )

    async def get_index_perps(self, base: str | None = None) -> dict[str, Any]:
        """GET `/api/v1/index/perps` — all perpetuals with tracked index compositions across venues."""
        norm_base = _opt_upper(base)
        return await self._get(
            "/api/v1/index/perps",
            {"base": norm_base} if norm_base is not None else None,
        )

    async def get_dex(self, asset: str) -> dict[str, Any]:
        """GET `/api/v1/dex` — DEX aggregator / pool token quotes and liquidity for an asset."""
        return await self._get(
            "/api/v1/dex",
            {"asset": _require_non_empty("asset", asset).upper()},
        )

    # ── History ───────────────────────────────────────────────────────────────

    async def get_spread_chart(
        self,
        buy: str,
        sell: str,
        from_ts: int | None = None,
        to_ts: int | None = None,
        step: int | None = None,
    ) -> dict[str, Any]:
        """GET `/api/v1/chart/spread` — historical spread & leg price series (History 1/s).

        Note: `from_ts` and `to_ts` are Unix SECONDS (not milliseconds);
        `step` must be one of `{1, 60, 300, 1800, 3600, 86400}`.
        """
        return await self._get(
            "/api/v1/chart/spread",
            {
                "buy": _require_non_empty("buy", buy),
                "sell": _require_non_empty("sell", sell),
                "from": from_ts,
                "to": to_ts,
                "step": step,
            },
        )

    async def get_asset_chart(
        self,
        base: str,
        window: str | None = "7d",
    ) -> dict[str, Any]:
        """GET `/api/v1/chart/asset` — per-asset historical spread distribution (History 1/s)."""
        return await self._get(
            "/api/v1/chart/asset",
            {
                "base": _require_non_empty("base", base).upper(),
                "window": _opt_lower(window),
            },
        )
