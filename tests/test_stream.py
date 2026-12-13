"""Unit tests for the stateful WebSocket v2 client `CountroomStream`."""

from __future__ import annotations

import json
from typing import Any

import pytest
from websockets.exceptions import ConnectionClosedError, InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response as WsHttpResponse

from countroom import (
    CountroomAuthError,
    CountroomQuotaError,
    CountroomScopeError,
    CountroomStream,
    CountroomStreamFatalError,
    StreamEvent,
)


class FakeWebSocket:
    """In-memory async WebSocket double implementing `send`, `recv`, `close`."""

    def __init__(
        self,
        incoming: list[dict[str, Any] | BaseException],
        *,
        close_code: int | None = None,
        close_reason: str = "",
    ) -> None:
        self._incoming = list(incoming)
        self.sent: list[dict[str, Any]] = []
        self.closed = False
        self.close_code = close_code
        self.close_reason = close_reason

    async def send(self, data: str) -> None:
        self.sent.append(json.loads(data))

    async def recv(self) -> str:
        if not self._incoming:
            code = self.close_code if self.close_code is not None else 1000
            raise ConnectionClosedError(Close(code, self.close_reason), None)
        item = self._incoming.pop(0)
        if isinstance(item, BaseException):
            raise item
        return json.dumps(item)

    async def close(self) -> None:
        self.closed = True


class FakeConnectionContext:
    def __init__(self, ws_or_exc: FakeWebSocket | BaseException) -> None:
        self._ws_or_exc = ws_or_exc

    async def __aenter__(self) -> FakeWebSocket:
        if isinstance(self._ws_or_exc, BaseException):
            raise self._ws_or_exc
        return self._ws_or_exc

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if isinstance(self._ws_or_exc, FakeWebSocket):
            await self._ws_or_exc.close()


class FakeConnector:
    """Scripted connector returning pre-baked FakeWebSockets or handshake errors."""

    def __init__(self, sessions: list[FakeWebSocket | BaseException]) -> None:
        self._sessions = list(sessions)
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url: str, **kwargs: Any) -> FakeConnectionContext:
        self.calls.append({"url": url, **kwargs})
        if not self._sessions:
            raise AssertionError("Unexpected extra reconnect attempt")
        return FakeConnectionContext(self._sessions.pop(0))


def _row(row_id: str, net_pct: float = 0.5, base: str = "BTC") -> dict[str, Any]:
    return {
        "id": row_id,
        "kind": "spot-perp",
        "base": base,
        "buy": {
            "venue": "binance",
            "market": "spot",
            "symbol": f"{base}USDT",
            "price": "100.00",
            "qty": "5.0",
            "updatedAt": 1700000000000,
        },
        "sell": {
            "venue": "bybit",
            "market": "perp",
            "symbol": f"{base}USDT",
            "price": "100.60",
            "qty": "5.0",
            "updatedAt": 1700000000000,
        },
        "entryPct": 0.6,
        "netPct": net_pct,
        "topNotional": 500.0,
        "openedAt": 1700000000000,
        "flags": [],
        "identity": {"verdict": "same"},
    }


class TestCountroomStreamAuthAndView:
    def test_missing_api_key_raises_auth_error(self) -> None:
        with pytest.raises(CountroomAuthError) as exc_info:
            CountroomStream()
        assert exc_info.value.reason == "signin"

    def test_key_in_ws_url_is_rejected(self) -> None:
        with pytest.raises(ValueError):
            CountroomStream(
                api_key="cr_live_abc",
                url="wss://countroom.org/api/v2/ws?key=cr_live_abc",
            )

    async def test_auth_header_and_view_clamping(self) -> None:
        secret = "cr_live_" + ("9f" * 32)
        ws = FakeWebSocket(
            [
                {"type": "ack", "id": 1},
                {"type": "snapshot", "seq": 10, "ts": 1700000000000, "total": 1, "matching": 1, "rows": [_row("r1")]},
            ]
        )
        connector = FakeConnector([ws])
        stream = CountroomStream(
            api_key=secret,
            limit=2500,  # must clamp to 500
            bases=[f"coin{i}" for i in range(30)],  # must uppercase & clamp to 20
            keep=[f"ID{i}" for i in range(25)],  # must clamp to 20
            prefetch=[f"  pf{i} " for i in range(30)],  # must uppercase, trim & clamp to 20
            filters={"assetClasses": ["crypto"]},
            sort={"key": "net", "dir": "desc"},
            reconnect=False,
            connector=connector,
        )

        assert secret not in repr(stream)

        events: list[StreamEvent] = []
        async with stream:
            async for event in stream:
                events.append(event)
                break

        assert len(connector.calls) == 1
        call = connector.calls[0]
        assert call["url"] == "wss://countroom.org/api/v2/ws"
        assert secret not in call["url"]
        assert call["additional_headers"]["Authorization"] == f"Bearer {secret}"

        assert len(ws.sent) == 1
        sent_view = ws.sent[0]
        assert sent_view["type"] == "view"
        assert sent_view["id"] == 1
        assert sent_view["limit"] == 500
        assert sent_view["bases"] == [f"COIN{i}" for i in range(20)]
        assert len(sent_view["keep"]) == 20
        assert sent_view["prefetch"] == [f"PF{i}" for i in range(20)]
        assert sent_view["filters"] == {"assetClasses": ["crypto"]}
        assert sent_view["sort"] == {"key": "net", "dir": "desc"}

        assert len(events) == 1
        assert events[0].kind == "snapshot"
        assert events[0].seq == 10

    @pytest.mark.parametrize(
        "bad_prefetch",
        [
            20,
            0,
            1.5,
            True,
            False,
            "BTC",
            b"BTC",
            {"BTC": 1},
            ["BTC", 123],
        ],
    )
    async def test_invalid_prefetch_types_raise_type_error(self, bad_prefetch: Any) -> None:
        with pytest.raises(TypeError, match="prefetch must be a sequence of asset ticker strings"):
            CountroomStream(api_key="cr_live_test", prefetch=bad_prefetch)  # type: ignore[arg-type]

        with pytest.raises(TypeError, match="prefetch must be a sequence of asset ticker strings"):
            CountroomStream(api_key="cr_live_test", view={"prefetch": bad_prefetch})

        stream = CountroomStream(api_key="cr_live_test")
        with pytest.raises(TypeError, match="prefetch must be a sequence of asset ticker strings"):
            await stream.update_view(prefetch=bad_prefetch)  # type: ignore[arg-type]

    async def test_empty_prefetch_is_omitted_and_update_view_normalizes_or_clears(self) -> None:
        ws = FakeWebSocket(
            [
                {"type": "ack", "id": 1},
                {"type": "snapshot", "seq": 1, "ts": 1000, "total": 1, "matching": 1, "rows": [_row("r1")]},
                {"type": "ack", "id": 2},
                {"type": "snapshot", "seq": 2, "ts": 1500, "total": 1, "matching": 1, "rows": [_row("r1")]},
                {"type": "ack", "id": 3},
                {"type": "snapshot", "seq": 3, "ts": 2000, "total": 1, "matching": 1, "rows": [_row("r1")]},
            ]
        )
        connector = FakeConnector([ws])
        stream = CountroomStream(
            api_key="cr_live_test",
            group=True,
            prefetch=["   ", ""],
            reconnect=False,
            connector=connector,
        )

        seen = 0
        async with stream:
            async for _ in stream:
                seen += 1
                if seen == 1:
                    await stream.update_view(prefetch=(" btc ", "eth", "  ", "sol"))
                elif seen == 2:
                    await stream.update_view(prefetch=[])
                elif seen == 3:
                    break

        assert len(ws.sent) == 3
        assert "prefetch" not in ws.sent[0]
        assert ws.sent[1]["prefetch"] == ["BTC", "ETH", "SOL"]
        assert "prefetch" not in ws.sent[2]


class TestCountroomStreamProtocol:
    async def test_discards_pre_ack_frames_and_applies_snapshot_delta_fill(self) -> None:
        ws = FakeWebSocket(
            [
                # Pre-ack frames MUST be discarded!
                {"type": "snapshot", "seq": 1, "ts": 1, "total": 1, "matching": 1, "rows": [_row("stale-pre-ack")]},
                {"type": "delta", "seq": 2, "ts": 2, "upsert": [_row("stale-delta")]},
                {"type": "ack", "id": 999},  # wrong ack id -> discard!
                # Matching ack for view id=1
                {"type": "ack", "id": 1},
                # Snapshot
                {
                    "type": "snapshot",
                    "seq": 100,
                    "ts": 1700000001000,
                    "total": 500,
                    "matching": 3,
                    "rows": [_row("r1", 0.5), _row("r2", 0.4), _row("r3", 0.3)],
                },
                # Delta seq=101: upsert r1 & r4, remove r2, leave r3
                {
                    "type": "delta",
                    "seq": 101,
                    "ts": 1700000001500,
                    "total": 501,
                    "matching": 2,
                    "upsert": [_row("r1", 0.9), _row("r4", 0.7)],
                    "remove": ["r2"],
                    "leave": ["r3"],
                },
                # Fill frame (grouped prefetch, no seq)
                {
                    "type": "fill",
                    "ts": 1700000001600,
                    "rows": [_row("r5", 0.6)],
                },
            ]
        )
        connector = FakeConnector([ws])
        stream = CountroomStream(
            api_key="cr_live_test",
            reconnect=False,
            connector=connector,
        )

        events: list[StreamEvent] = []
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) == 3:
                    break

        assert [e.kind for e in events] == ["snapshot", "delta", "fill"]

        # Snapshot check (pre-ack frames completely discarded)
        assert events[0].seq == 100
        assert set(events[0].rows.keys()) == {"r1", "r2", "r3"}
        assert "stale-pre-ack" not in events[0].rows

        # Delta check: r1 updated, r4 inserted, r2 removed, r3 left
        assert events[1].seq == 101
        assert set(events[1].rows.keys()) == {"r1", "r4"}
        assert events[1].rows["r1"]["netPct"] == 0.9
        assert events[1].rows["r4"]["netPct"] == 0.7
        assert events[1].total == 501
        assert events[1].matching == 2

        # Fill check: adds r5 without advancing seq
        assert events[2].seq == 101
        assert set(events[2].rows.keys()) == {"r1", "r4", "r5"}
        assert stream.last_seq == 101

    async def test_sequence_gap_triggers_reconnect_and_resync(self) -> None:
        sleeps: list[float] = []

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)

        ws1 = FakeWebSocket(
            [
                {"type": "ack", "id": 1},
                {"type": "snapshot", "seq": 10, "ts": 1000, "total": 1, "matching": 1, "rows": [_row("r1")]},
                # Gap! Expected seq=11, received seq=13 -> must reconnect!
                {"type": "delta", "seq": 13, "ts": 2000, "upsert": [_row("corrupt")]},
            ]
        )
        ws2 = FakeWebSocket(
            [
                {"type": "ack", "id": 2},
                {"type": "snapshot", "seq": 25, "ts": 3000, "total": 1, "matching": 1, "rows": [_row("r-fresh")]},
                {"type": "delta", "seq": 26, "ts": 3500, "total": 1, "matching": 1, "upsert": [_row("r-next")]},
            ]
        )
        connector = FakeConnector([ws1, ws2])
        stream = CountroomStream(
            api_key="cr_live_test",
            backoff_initial=0.25,
            backoff_jitter=0.0,
            connector=connector,
            sleep_fn=fake_sleep,
        )

        events: list[StreamEvent] = []
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) == 3:
                    break

        assert len(connector.calls) == 2
        assert ws1.sent[0]["id"] == 1
        assert ws2.sent[0]["id"] == 2
        assert sleeps == [0.25]

        assert [e.kind for e in events] == ["snapshot", "snapshot", "delta"]
        assert [e.seq for e in events] == [10, 25, 26]
        assert "corrupt" not in events[1].rows
        assert set(events[2].rows.keys()) == {"r-fresh", "r-next"}

    async def test_transient_drop_reconnects_with_backoff(self) -> None:
        sleeps: list[float] = []

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)

        ws1 = FakeWebSocket(
            [
                {"type": "ack", "id": 1},
                {"type": "snapshot", "seq": 1, "ts": 1000, "total": 1, "matching": 1, "rows": [_row("r1")]},
                ConnectionClosedError(Close(1006, "abnormal drop"), None),
            ]
        )
        ws2 = FakeWebSocket(
            [
                {"type": "ack", "id": 2},
                {"type": "snapshot", "seq": 5, "ts": 2000, "total": 1, "matching": 1, "rows": [_row("r2")]},
            ]
        )
        connector = FakeConnector([ws1, ws2])
        stream = CountroomStream(
            api_key="cr_live_test",
            backoff_initial=0.5,
            backoff_jitter=0.0,
            connector=connector,
            sleep_fn=fake_sleep,
        )

        events: list[StreamEvent] = []
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) == 2:
                    break

        assert len(connector.calls) == 2
        assert sleeps == [0.5]
        assert [e.seq for e in events] == [1, 5]

    async def test_update_view_discards_pre_ack_frames_and_resyncs(self) -> None:
        ws = FakeWebSocket(
            [
                {"type": "ack", "id": 1},
                {"type": "snapshot", "seq": 10, "ts": 1000, "total": 1, "matching": 1, "rows": [_row("r1")]},
                # After update_view(id=2), old view deltas MUST be discarded until ack id=2!
                {"type": "delta", "seq": 11, "ts": 1100, "upsert": [_row("old-view-stale")]},
                {"type": "ack", "id": 2},
                {"type": "snapshot", "seq": 50, "ts": 1200, "total": 1, "matching": 1, "rows": [_row("r-new-view")]},
            ]
        )
        connector = FakeConnector([ws])
        stream = CountroomStream(
            api_key="cr_live_test",
            limit=500,
            reconnect=False,
            connector=connector,
        )

        events: list[StreamEvent] = []
        async with stream:
            async for event in stream:
                events.append(event)
                if len(events) == 1:
                    new_id = await stream.update_view(limit=100, sort={"key": "entry", "dir": "desc"})
                    assert new_id == 2
                elif len(events) == 2:
                    break

        assert len(ws.sent) == 2
        assert ws.sent[1]["id"] == 2
        assert ws.sent[1]["limit"] == 100
        assert [e.seq for e in events] == [10, 50]
        assert set(events[1].rows.keys()) == {"r-new-view"}
        assert "old-view-stale" not in events[1].rows


class TestCountroomStreamFatalHalts:
    @pytest.mark.parametrize(
        ("close_code", "close_reason"),
        [
            (4001, "key_revoked"),
            (4001, "access ended"),
            (4009, "replaced by new session"),
        ],
    )
    async def test_halts_immediately_on_4001_and_4009_without_reconnect(
        self, close_code: int, close_reason: str
    ) -> None:
        sleeps: list[float] = []

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)

        ws = FakeWebSocket(
            [
                {"type": "ack", "id": 1},
                {"type": "snapshot", "seq": 7, "ts": 1000, "total": 1, "matching": 1, "rows": [_row("r1")]},
                ConnectionClosedError(Close(close_code, close_reason), None),
            ]
        )
        connector = FakeConnector([ws])
        stream = CountroomStream(
            api_key="cr_live_test",
            reconnect=True,
            connector=connector,
            sleep_fn=fake_sleep,
        )

        received: list[StreamEvent] = []
        with pytest.raises(CountroomStreamFatalError) as exc_info:
            async with stream:
                async for event in stream:
                    received.append(event)

        assert len(received) == 1
        assert len(connector.calls) == 1  # ZERO reconnect attempts!
        assert sleeps == []  # ZERO backoff sleep!
        assert exc_info.value.code == close_code
        assert exc_info.value.close_reason == close_reason

    async def test_halts_immediately_on_4001_during_ack_phase(self) -> None:
        ws = FakeWebSocket([ConnectionClosedError(Close(4001, "daily_quota"), None)])
        connector = FakeConnector([ws])
        stream = CountroomStream(
            api_key="cr_live_test",
            reconnect=True,
            connector=connector,
        )

        with pytest.raises(CountroomStreamFatalError) as exc_info:
            async with stream:
                async for _ in stream:
                    pass

        assert len(connector.calls) == 1
        assert exc_info.value.code == 4001
        assert exc_info.value.close_reason == "daily_quota"

    @pytest.mark.parametrize(
        ("status", "body", "exc_cls"),
        [
            (401, b'{"error":"invalid api key","reason":"api_key"}', CountroomAuthError),
            (403, b'{"error":"forbidden","reason":"key_scope"}', CountroomScopeError),
            (429, b'{"error":"daily cap","reason":"daily_quota"}', CountroomQuotaError),
            (429, bytearray(b'{"error":"daily cap","reason":"daily_quota"}'), CountroomQuotaError),
            (429, bytearray(b'{"error":"too many subnets","reason":"key_ip_limit"}'), CountroomQuotaError),
        ],
    )
    async def test_handshake_fatal_http_errors_halt_without_reconnect(
        self, status: int, body: bytes | bytearray, exc_cls: type[Exception]
    ) -> None:
        resp = WsHttpResponse(status_code=status, reason_phrase="Error", headers={}, body=body)
        connector = FakeConnector([InvalidStatus(resp)])
        stream = CountroomStream(
            api_key="cr_live_test",
            reconnect=True,
            connector=connector,
        )

        with pytest.raises(exc_cls):
            async with stream:
                async for _ in stream:
                    pass

        assert len(connector.calls) == 1
