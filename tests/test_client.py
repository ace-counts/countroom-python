"""Unit tests for sync `CountroomClient` and async `AsyncCountroomClient`."""

from __future__ import annotations

import pathlib
import py_compile
from typing import Any, get_args

import httpx
import pytest

from countroom import (
    AsyncCountroomClient,
    CountroomAuthError,
    CountroomClient,
    CountroomError,
    CountroomQuotaError,
    CountroomRateLimitError,
    CountroomScopeError,
    OpportunityKind,
)


def _json_response(
    payload: Any,
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    merged = {"content-type": "application/json"}
    if headers:
        merged.update(headers)
    return httpx.Response(status_code=status_code, json=payload, headers=merged)


# ── Authentication & Public Mode ──────────────────────────────────────────────


class TestPublicAndAuth:
    def test_public_endpoints_work_without_api_key(self) -> None:
        seen_requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_requests.append(request)
            if request.url.path == "/api/v1/status":
                return _json_response({"now": 1700000000000, "state": "live", "liveFeeds": 55, "feeds": []})
            if request.url.path == "/api/v1/venues":
                return _json_response({"ts": 1700000000000, "count": 1, "venues": []})
            if request.url.path == "/api/v1/preview":
                return _json_response({"ts": 1700000000000, "total": 9, "rows": []})
            return httpx.Response(404, text="not found", headers={"content-type": "text/plain"})

        with CountroomClient(transport=httpx.MockTransport(handler)) as client:
            assert client.is_authenticated is False
            assert client.get_status()["state"] == "live"
            assert client.get_venues()["count"] == 1
            assert client.get_preview()["total"] == 9

        assert len(seen_requests) == 3
        for req in seen_requests:
            assert "authorization" not in req.headers
            assert "cr_live_" not in str(req.url)

    def test_env_api_key_sent_in_bearer_header_never_in_query_or_repr(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        secret = "cr_live_" + ("a1" * 32)
        monkeypatch.setenv("COUNTROOM_API_KEY", secret)
        seen_headers: list[httpx.Headers] = []
        seen_urls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(request.headers)
            seen_urls.append(str(request.url))
            return _json_response({"ts": 1, "total": 0, "rows": []})

        with CountroomClient(transport=httpx.MockTransport(handler)) as client:
            assert client.is_authenticated is True
            assert secret not in repr(client)
            client.get_opportunities("BTC")

        assert seen_headers[0]["authorization"] == f"Bearer {secret}"
        assert secret not in seen_urls[0]

    def test_empty_string_api_key_forces_public_mode(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("COUNTROOM_API_KEY", "cr_live_" + ("b2" * 32))
        seen_headers: list[httpx.Headers] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(request.headers)
            return _json_response({"ts": 1, "count": 0, "venues": []})

        with CountroomClient(api_key="", transport=httpx.MockTransport(handler)) as client:
            assert client.is_authenticated is False
            client.get_venues()

        assert "authorization" not in seen_headers[0]


# ── ETag / 304 Caching ────────────────────────────────────────────────────────


class TestETagCaching:
    def test_sync_etag_cache_returns_cached_payload_on_304(self) -> None:
        calls = 0
        if_none_match_seen: list[str | None] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            if_none_match_seen.append(request.headers.get("if-none-match"))
            if calls == 1:
                return _json_response(
                    {"ts": 100, "count": 2, "venues": [{"venue": "binance"}]},
                    headers={"ETag": '"v1-venues"'},
                )
            if calls == 2:
                assert request.headers.get("if-none-match") == '"v1-venues"'
                return httpx.Response(304)
            return _json_response(
                {"ts": 200, "count": 3, "venues": [{"venue": "binance"}, {"venue": "bybit"}]},
                headers={"ETag": '"v2-venues"'},
            )

        with CountroomClient(transport=httpx.MockTransport(handler)) as client:
            first = client.get_venues()
            assert first["count"] == 2
            # Mutate returned object; cache must remain intact.
            first["venues"].append({"venue": "mutated"})

            second = client.get_venues()
            assert second["count"] == 2
            assert second["venues"] == [{"venue": "binance"}]

            third = client.get_venues()
            assert third["count"] == 3

            client.clear_cache()
            # After clearing cache, If-None-Match must not be sent.
            calls = 0
            client.get_venues()

        assert if_none_match_seen == [None, '"v1-venues"', '"v1-venues"', None]

    async def test_async_etag_cache_returns_cached_payload_on_304(self) -> None:
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            if calls == 1:
                return _json_response(
                    {"now": 1700000000000, "state": "live", "liveFeeds": 55, "feeds": []},
                    headers={"ETag": '"status-1"'},
                )
            assert request.headers.get("if-none-match") == '"status-1"'
            return httpx.Response(304)

        async with AsyncCountroomClient(transport=httpx.MockTransport(handler)) as client:
            first = await client.get_status()
            second = await client.get_status()

        assert first == second
        assert calls == 2


# ── Rate Limits, Quotas & Error Handling ──────────────────────────────────────


class TestErrorsAndRetries:
    @pytest.mark.parametrize("reason", ["key_rate", "key_history_rate"])
    def test_sync_retries_bounded_429_rate_limits_with_retry_after(self, reason: str) -> None:
        attempts = 0
        sleeps: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts <= 2:
                return _json_response(
                    {"error": "rate limit exceeded", "reason": reason},
                    status_code=429,
                    headers={"Retry-After": "1.5"},
                )
            return _json_response({"ok": True})

        with CountroomClient(
            api_key="cr_live_test",
            max_retries=3,
            sleep_fn=sleeps.append,
            transport=httpx.MockTransport(handler),
        ) as client:
            result = client.get_rows(base="BTC")

        assert result == {"ok": True}
        assert attempts == 3
        assert sleeps == [1.5, 1.5]

    def test_sync_raises_rate_limit_error_after_max_retries(self) -> None:
        attempts = 0
        sleeps: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return _json_response(
                {"error": "slow down", "reason": "key_rate"},
                status_code=429,
                headers={"Retry-After": "2"},
            )

        with CountroomClient(
            api_key="cr_live_test",
            max_retries=2,
            sleep_fn=sleeps.append,
            transport=httpx.MockTransport(handler),
        ) as client:
            with pytest.raises(CountroomRateLimitError) as exc_info:
                client.get_rows(base="ETH")

        assert attempts == 3  # initial + 2 retries
        assert sleeps == [2.0, 2.0]
        assert exc_info.value.status_code == 429
        assert exc_info.value.reason == "key_rate"
        assert exc_info.value.retry_after == 2.0

    @pytest.mark.parametrize("reason", ["daily_quota", "key_ip_limit"])
    def test_sync_quota_429_raises_immediately_without_retry(self, reason: str) -> None:
        attempts = 0
        sleeps: list[float] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return _json_response(
                {"error": f"quota hit: {reason}", "reason": reason},
                status_code=429,
                headers={"Retry-After": "60"},
            )

        with CountroomClient(
            api_key="cr_live_test",
            max_retries=3,
            sleep_fn=sleeps.append,
            transport=httpx.MockTransport(handler),
        ) as client:
            with pytest.raises(CountroomQuotaError) as exc_info:
                client.get_rows(base="BTC")

        assert attempts == 1
        assert sleeps == []
        assert exc_info.value.status_code == 429
        assert exc_info.value.reason == reason

    @pytest.mark.parametrize("reason", ["daily_quota", "key_ip_limit"])
    async def test_async_quota_429_raises_immediately_without_retry(self, reason: str) -> None:
        attempts = 0
        sleeps: list[float] = []

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return _json_response(
                {"error": "quota exceeded", "reason": reason},
                status_code=429,
            )

        async with AsyncCountroomClient(
            api_key="cr_live_test",
            max_retries=3,
            sleep_fn=fake_sleep,
            transport=httpx.MockTransport(handler),
        ) as client:
            with pytest.raises(CountroomQuotaError) as exc_info:
                await client.get_funding(spot="shared")

        assert attempts == 1
        assert sleeps == []
        assert exc_info.value.reason == reason

    async def test_async_retries_429_key_history_rate(self) -> None:
        attempts = 0
        sleeps: list[float] = []

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return _json_response(
                    {"error": "history bucket", "reason": "key_history_rate"},
                    status_code=429,
                    headers={"Retry-After": "1"},
                )
            return _json_response({"t": [1700000000], "entry": [0.42]})

        async with AsyncCountroomClient(
            api_key="cr_live_test",
            max_retries=2,
            sleep_fn=fake_sleep,
            transport=httpx.MockTransport(handler),
        ) as client:
            chart = await client.get_spread_chart(
                "binance:spot:BTCUSDT", "bybit:perp:BTCUSDT", from_ts=1700000000, step=60
            )

        assert chart["t"] == [1700000000]
        assert attempts == 2
        assert sleeps == [1.0]

    @pytest.mark.parametrize(
        ("status", "reason", "exc_cls"),
        [
            (401, "signin", CountroomAuthError),
            (401, "key_revoked", CountroomAuthError),
            (402, "api_subscription", CountroomAuthError),
            (403, "key_scope", CountroomScopeError),
            (429, "rotate_rate", CountroomRateLimitError),
        ],
    )
    def test_auth_and_scope_errors(
        self, status: int, reason: str, exc_cls: type[CountroomError]
    ) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return _json_response({"error": "denied", "reason": reason}, status_code=status)

        with CountroomClient(
            api_key="cr_live_test", transport=httpx.MockTransport(handler)
        ) as client:
            with pytest.raises(exc_cls) as exc_info:
                client.get_rows_summary()

        assert exc_info.value.status_code == status
        assert exc_info.value.reason == reason

    @pytest.mark.parametrize("status,body", [(404, "pair not found\n"), (400, "invalid base\n"), (503, "upstream unavailable\n")])
    def test_text_plain_errors_never_crash_json_decoder(self, status: int, body: str) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                status_code=status,
                text=body,
                headers={"content-type": "text/plain; charset=utf-8"},
            )

        with CountroomClient(
            api_key="cr_live_test", transport=httpx.MockTransport(handler)
        ) as client:
            with pytest.raises(CountroomError) as exc_info:
                client.get_opportunity("binance:spot:NOPE", "bybit:spot:NOPE")

        assert exc_info.value.status_code == status
        assert exc_info.value.reason is None
        assert body.strip() in str(exc_info.value)

    def test_non_json_200_raises_clean_countroom_error(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                status_code=200,
                text="<html>gateway page</html>",
                headers={"content-type": "text/html"},
            )

        with CountroomClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(CountroomError) as exc_info:
                client.get_status()

        assert exc_info.value.status_code == 200


# ── Complete 27-Route Contract Verification ───────────────────────────────────


ALL_27_ROUTE_CASES: list[tuple[str, tuple[Any, ...], dict[str, Any], str, dict[str, str]]] = [
    # Public (3)
    ("get_status", (), {}, "/api/v1/status", {}),
    ("get_venues", (), {}, "/api/v1/venues", {}),
    ("get_preview", (), {}, "/api/v1/preview", {}),
    # Spreads (4)
    ("get_rows", (), {"base": "BTC", "limit": 100}, "/api/v1/rows", {"base": "BTC", "limit": "100"}),
    ("get_rows_summary", (), {}, "/api/v1/rows/summary", {}),
    (
        "get_opportunity",
        ("binance:spot:BTCUSDT", "bybit:perp:BTCUSDT"),
        {},
        "/api/v1/opportunity",
        {"buy": "binance:spot:BTCUSDT", "sell": "bybit:perp:BTCUSDT"},
    ),
    ("get_opportunities", ("ETH",), {}, "/api/v1/opportunities", {"base": "ETH"}),
    # Funding & Borrow (5)
    (
        "get_funding",
        (),
        {"base": "BTC", "spot": "shared", "since": 42},
        "/api/v1/funding",
        {"base": "BTC", "spot": "shared", "since": "42"},
    ),
    (
        "get_funding_stats",
        (),
        {"window": "30d", "venue": "binance", "base": "BTC"},
        "/api/v1/funding/stats",
        {"window": "30d", "venue": "binance", "base": "BTC"},
    ),
    (
        "get_funding_history",
        ("binance:perp:BTCUSDT",),
        {"from_ts": 1700000000, "to_ts": 1700086400},
        "/api/v1/funding/history",
        {"key": "binance:perp:BTCUSDT", "from": "1700000000", "to": "1700086400"},
    ),
    ("get_borrow", ("ETH",), {"venue": "binance"}, "/api/v1/borrow", {"asset": "ETH", "venue": "binance"}),
    ("get_borrow_summary", (), {}, "/api/v1/borrow/summary", {}),
    # Books & Markets (6)
    (
        "get_books",
        ("binance:spot:BTCUSDT", "okx:perp:BTC-USDT-SWAP"),
        {},
        "/api/v1/books",
        {"buy": "binance:spot:BTCUSDT", "sell": "okx:perp:BTC-USDT-SWAP"},
    ),
    (
        "get_quotes",
        (),
        {"bases": ["BTC", "ETH"], "all_markets": True},
        "/api/v1/quotes",
        {"bases": "BTC,ETH", "all": "1"},
    ),
    ("get_legs", ("SOL",), {}, "/api/v1/legs", {"base": "SOL"}),
    ("get_instrument", ("binance:spot:BTCUSDT",), {}, "/api/v1/instrument", {"key": "binance:spot:BTCUSDT"}),
    (
        "search_instruments",
        ("PEPE",),
        {"venue": "bybit", "market": "perp", "limit": 25},
        "/api/v1/instruments/search",
        {"q": "PEPE", "venue": "bybit", "market": "perp", "limit": "25"},
    ),
    ("get_assets", (), {"base": ["BTC", "SOL"]}, "/api/v1/assets", {"base": "BTC,SOL"}),
    # Networks & Risk (7)
    ("get_networks", ("USDT",), {}, "/api/v1/networks", {"asset": "USDT"}),
    ("get_networks_summary", (), {}, "/api/v1/networks/summary", {}),
    ("get_depegs", (), {}, "/api/v1/depegs", {}),
    ("get_sessions", (), {}, "/api/v1/sessions", {}),
    ("get_index", ("BTC",), {}, "/api/v1/index", {"asset": "BTC"}),
    ("get_index_perps", (), {}, "/api/v1/index/perps", {}),
    ("get_dex", ("SOL",), {}, "/api/v1/dex", {"asset": "SOL"}),
    # History (2)
    (
        "get_spread_chart",
        ("binance:spot:BTCUSDT", "bybit:perp:BTCUSDT"),
        {"from_ts": 1700000000, "to_ts": 1700003600, "step": 60},
        "/api/v1/chart/spread",
        {
            "buy": "binance:spot:BTCUSDT",
            "sell": "bybit:perp:BTCUSDT",
            "from": "1700000000",
            "to": "1700003600",
            "step": "60",
        },
    ),
    (
        "get_asset_chart",
        ("BTC",),
        {"window": "30d"},
        "/api/v1/chart/asset",
        {"base": "BTC", "window": "30d"},
    ),
]


def test_all_27_routes_are_tested() -> None:
    assert len(ALL_27_ROUTE_CASES) == 27
    paths = {case[3] for case in ALL_27_ROUTE_CASES}
    assert len(paths) == 27


@pytest.mark.parametrize("method_name,args,kwargs,expected_path,expected_params", ALL_27_ROUTE_CASES)
def test_sync_route_mapping(
    method_name: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    expected_path: str,
    expected_params: dict[str, str],
) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _json_response({"route": request.url.path})

    with CountroomClient(api_key="cr_live_test", transport=httpx.MockTransport(handler)) as client:
        fn = getattr(client, method_name)
        res = fn(*args, **kwargs)

    assert res == {"route": expected_path}
    assert len(captured) == 1
    assert captured[0].url.path == expected_path
    assert dict(captured[0].url.params) == expected_params


@pytest.mark.parametrize("method_name,args,kwargs,expected_path,expected_params", ALL_27_ROUTE_CASES)
async def test_async_route_mapping(
    method_name: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    expected_path: str,
    expected_params: dict[str, str],
) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _json_response({"route": request.url.path})

    async with AsyncCountroomClient(
        api_key="cr_live_test", transport=httpx.MockTransport(handler)
    ) as client:
        fn = getattr(client, method_name)
        res = await fn(*args, **kwargs)

    assert res == {"route": expected_path}
    assert len(captured) == 1
    assert captured[0].url.path == expected_path
    assert dict(captured[0].url.params) == expected_params


def test_required_base_validation_on_get_opportunities() -> None:
    with CountroomClient(api_key="cr_live_test", transport=httpx.MockTransport(lambda r: _json_response({}))) as client:
        with pytest.raises(ValueError):
            client.get_opportunities("")


def test_p5_contract_query_mappings_and_validation() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _json_response({"ok": True})

    with CountroomClient(api_key="cr_live_test", transport=httpx.MockTransport(handler)) as client:
        # get_funding_stats maps days -> window and defaults to 7d; rejects 90
        client.get_funding_stats()
        client.get_funding_stats(days=30)
        with pytest.raises(ValueError):
            client.get_funding_stats(days=90)
        with pytest.raises(ValueError):
            client.get_funding_stats(window="90d")

        # get_funding_history composes venue + symbol into key=<venue>:perp:<symbol>
        client.get_funding_history(venue="binance", symbol="BTCUSDT", from_ts=1700000000)
        with pytest.raises(ValueError):
            client.get_funding_history()

        # get_legs supports ?keys= (1..20 keys) as well as ?base=
        client.get_legs(keys=["binance:spot:BTCUSDT", "bybit:perp:BTCUSDT"])
        with pytest.raises(ValueError):
            client.get_legs()
        with pytest.raises(ValueError):
            client.get_legs(base="BTC", keys=["binance:spot:BTCUSDT"])
        with pytest.raises(ValueError):
            client.get_legs(keys=[f"binance:spot:C{i}USDT" for i in range(21)])

        # get_borrow and get_dex require non-empty asset
        with pytest.raises(ValueError):
            client.get_borrow("")
        with pytest.raises(ValueError):
            client.get_dex("")

    assert [dict(r.url.params) for r in captured] == [
        {"window": "7d"},
        {"window": "30d"},
        {"key": "binance:perp:BTCUSDT", "from": "1700000000"},
        {"keys": "binance:spot:BTCUSDT,bybit:perp:BTCUSDT"},
    ]


def test_examples_compile_cleanly_and_funding_delta_merges_without_clobbering() -> None:
    import importlib.util

    examples_dir = pathlib.Path(__file__).resolve().parent.parent / "examples"
    files = sorted(examples_dir.glob("*.py"))
    assert len(files) == 4
    for path in files:
        py_compile.compile(str(path), doraise=True)

    spec = importlib.util.spec_from_file_location("funding_carry_ex", examples_dir / "04_funding_carry_scanner.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    state: dict[str, dict[str, Any]] = {}
    ver1 = mod._apply_funding_reply(
        state,
        {
            "version": 10,
            "rows": [
                {"venue": "binance", "symbol": "BTCUSDT", "base": "BTC", "rate": 0.0001, "mark": "68000.50", "spotList": 0},
                {"venue": "bybit", "symbol": "ETHUSDT", "base": "ETH", "rate": 0.0002, "mark": "3500.00", "spotList": 1},
            ],
        },
    )
    assert ver1 == 10
    assert set(state.keys()) == {"binance:BTCUSDT", "bybit:ETHUSDT"}

    ver2 = mod._apply_funding_reply(
        state,
        {
            "version": 11,
            "since": 10,
            "rows": [
                {"k": "binance:BTCUSDT", "set": {"rate": 0.0003}, "unset": ["mark"], "spotList": 2},
            ],
            "gone": ["bybit:ETHUSDT"],
        },
    )
    assert ver2 == 11
    assert set(state.keys()) == {"binance:BTCUSDT"}
    # Existing fields (venue, symbol, base) preserved while set/unset/spotList applied cleanly.
    assert state["binance:BTCUSDT"] == {
        "venue": "binance",
        "symbol": "BTCUSDT",
        "base": "BTC",
        "rate": 0.0003,
        "spotList": 2,
    }


def test_opportunity_kind_includes_cfd() -> None:
    assert set(get_args(OpportunityKind)) == {
        "spot-spot",
        "spot-perp",
        "perp-spot",
        "perp-perp",
        "spot-margin",
        "perp-margin",
        "cfd",
    }


CASE_NORMALIZATION_CASES: list[tuple[str, tuple[Any, ...], dict[str, Any], str, dict[str, str]]] = [
    (
        "get_rows",
        (),
        {"base": " btc ", "venue": " Binance ", "market": "Binance:Spot:BTCUSDT", "limit": 50},
        "/api/v1/rows",
        {"base": "BTC", "venue": "binance", "market": "binance:spot:BTCUSDT", "limit": "50"},
    ),
    (
        "get_opportunities",
        (" eth ",),
        {},
        "/api/v1/opportunities",
        {"base": "ETH"},
    ),
    (
        "get_funding",
        (),
        {"base": " btc, eth ", "spot": "SHARED"},
        "/api/v1/funding",
        {"base": "BTC,ETH", "spot": "shared"},
    ),
    (
        "get_funding",
        (),
        {"base": ["sol", " arb "]},
        "/api/v1/funding",
        {"base": "SOL,ARB"},
    ),
    (
        "get_quotes",
        (),
        {"bases": [" btc ", "eth, sol"]},
        "/api/v1/quotes",
        {"bases": "BTC,ETH,SOL"},
    ),
    (
        "get_funding_stats",
        (),
        {"window": "7D", "venue": " ByBit ", "base": " sol "},
        "/api/v1/funding/stats",
        {"window": "7d", "venue": "bybit", "base": "SOL"},
    ),
    (
        "get_funding_history",
        (),
        {"venue": " Binance ", "symbol": "BTCUSDT", "from_ts": 1700000000},
        "/api/v1/funding/history",
        {"key": "binance:perp:BTCUSDT", "from": "1700000000"},
    ),
    (
        "get_borrow",
        (" eth ",),
        {"venue": " OKX "},
        "/api/v1/borrow",
        {"asset": "ETH", "venue": "okx"},
    ),
    (
        "get_legs",
        (" sol ",),
        {},
        "/api/v1/legs",
        {"base": "SOL"},
    ),
    (
        "get_assets",
        (),
        {"base": " btc, sol "},
        "/api/v1/assets",
        {"base": "BTC,SOL"},
    ),
    (
        "get_networks",
        (" usdt ",),
        {},
        "/api/v1/networks",
        {"asset": "USDT"},
    ),
    (
        "get_index",
        (" btc ",),
        {},
        "/api/v1/index",
        {"asset": "BTC"},
    ),
    (
        "get_index_perps",
        (),
        {"base": " btc "},
        "/api/v1/index/perps",
        {"base": "BTC"},
    ),
    (
        "get_dex",
        (" pepe ",),
        {},
        "/api/v1/dex",
        {"asset": "PEPE"},
    ),
    (
        "get_asset_chart",
        (" btc ",),
        {"window": "30D"},
        "/api/v1/chart/asset",
        {"base": "BTC", "window": "30d"},
    ),
    (
        "search_instruments",
        (" pepe ",),
        {"venue": " XT ", "market": " PERP ", "limit": 100},
        "/api/v1/instruments/search",
        {"q": "pepe", "venue": "xt", "market": "perp", "limit": "100"},
    ),
]


@pytest.mark.parametrize(
    "method_name,args,kwargs,expected_path,expected_params",
    CASE_NORMALIZATION_CASES,
)
def test_sync_case_normalization(
    method_name: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    expected_path: str,
    expected_params: dict[str, str],
) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _json_response({"ok": True})

    with CountroomClient(api_key="cr_live_test", transport=httpx.MockTransport(handler)) as client:
        getattr(client, method_name)(*args, **kwargs)

    assert len(captured) == 1
    assert captured[0].url.path == expected_path
    assert dict(captured[0].url.params) == expected_params


@pytest.mark.parametrize(
    "method_name,args,kwargs,expected_path,expected_params",
    CASE_NORMALIZATION_CASES,
)
async def test_async_case_normalization(
    method_name: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    expected_path: str,
    expected_params: dict[str, str],
) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _json_response({"ok": True})

    async with AsyncCountroomClient(
        api_key="cr_live_test", transport=httpx.MockTransport(handler)
    ) as client:
        await getattr(client, method_name)(*args, **kwargs)

    assert len(captured) == 1
    assert captured[0].url.path == expected_path
    assert dict(captured[0].url.params) == expected_params
