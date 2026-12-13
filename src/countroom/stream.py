"""Stateful asynchronous WebSocket v2 client for `wss://countroom.org/api/v2/ws`."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
import copy
from dataclasses import dataclass
import json
import random
from typing import Any, Callable

from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from .client import SDK_USER_AGENT, _resolve_api_key
from .exceptions import (
    CountroomAuthError,
    CountroomError,
    CountroomQuotaError,
    CountroomScopeError,
    CountroomStreamFatalError,
)

DEFAULT_WS_URL = "wss://countroom.org/api/v2/ws"
MAX_VIEW_LIMIT = 500
MAX_VIEW_LIST_ITEMS = 20
MAX_VIEW_FRAME_BYTES = 256 * 1024
FATAL_CLOSE_CODES: frozenset[int] = frozenset({4001, 4009})
_PREFETCH_TYPE_ERROR = (
    "prefetch must be a sequence of asset ticker strings (e.g. ['BTC', 'ETH']), not int or str"
)


def _clamp_prefetch(prefetch: Sequence[str] | None) -> list[str] | None:
    """Validate, uppercase, trim, and clamp `prefetch` asset tickers to <= 20 items."""
    if prefetch is None:
        return None
    if isinstance(prefetch, (int, float, bool)) or isinstance(
        prefetch, (str, bytes, bytearray, Mapping)
    ):
        raise TypeError(_PREFETCH_TYPE_ERROR)
    if not isinstance(prefetch, Iterable):
        raise TypeError(_PREFETCH_TYPE_ERROR)
    items: list[str] = []
    for item in prefetch:
        if isinstance(item, (int, float, bool)) or not isinstance(item, str):
            raise TypeError(_PREFETCH_TYPE_ERROR)
        cleaned = item.strip().upper()
        if cleaned:
            items.append(cleaned)
    if not items:
        return None
    return items[:MAX_VIEW_LIST_ITEMS]


class _SequenceGapError(Exception):
    """Internal signal that a delta skipped a sequence number and needs resync."""

    def __init__(self, expected: int | None, received: Any) -> None:
        self.expected = expected
        self.received = received
        super().__init__(f"Sequence gap: expected {expected}, received {received}")


@dataclass(frozen=True, slots=True)
class StreamEvent:
    """Structured event emitted by `CountroomStream`."""

    kind: str
    seq: int | None
    ts: int | None
    rows: dict[str, dict[str, Any]]
    matching: int | None
    total: int | None
    raw: dict[str, Any]


def _extract_close_info(exc: BaseException | None, ws: Any = None) -> tuple[int | None, str]:
    """Extract WebSocket close code and reason without triggering deprecation warnings."""
    if exc is not None:
        rcvd = getattr(exc, "rcvd", None)
        if rcvd is not None:
            code = getattr(rcvd, "code", None)
            reason = getattr(rcvd, "reason", "") or ""
            return code, str(reason)
        if hasattr(exc, "close_code"):
            code = getattr(exc, "close_code", None)
            reason = getattr(exc, "close_reason", "") or ""
            if code is not None:
                return int(code), str(reason)
        if not isinstance(exc, ConnectionClosed) and hasattr(exc, "code"):
            code = getattr(exc, "code", None)
            reason = getattr(exc, "reason", "") or ""
            if code is not None:
                return int(code), str(reason)

    if ws is not None:
        ws_code = getattr(ws, "close_code", None)
        if ws_code is not None:
            ws_reason = getattr(ws, "close_reason", "") or ""
            return int(ws_code), str(ws_reason)

    return None, ""


def _map_handshake_error(exc: InvalidStatus) -> CountroomError | None:
    """Return a non-retryable `CountroomError` for fatal WS HTTP handshake statuses."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        return None

    raw_body = getattr(response, "body", b"")
    if isinstance(raw_body, (bytes, bytearray, memoryview)):
        text = bytes(raw_body).decode("utf-8", errors="replace").strip()
    else:
        text = str(raw_body or "").strip()

    message = text or f"WebSocket handshake failed with HTTP {status}"
    reason: str | None = None
    try:
        parsed = json.loads(text) if text else None
    except ValueError:
        parsed = None
    if isinstance(parsed, Mapping):
        message = str(parsed.get("error") or parsed.get("message") or message)
        if parsed.get("reason") is not None:
            reason = str(parsed["reason"])

    if status in (401, 402):
        return CountroomAuthError(
            message, status_code=status, reason=reason, response_text=text
        )
    if status == 403:
        return CountroomScopeError(
            message, status_code=status, reason=reason, response_text=text
        )
    if status == 429 and reason in ("daily_quota", "key_ip_limit"):
        return CountroomQuotaError(
            message, status_code=429, reason=reason, response_text=text
        )
    return None


class CountroomStream:
    """Stateful async client for `wss://countroom.org/api/v2/ws`.

    Protocol guarantees implemented:
    - Authenticates via `Authorization: Bearer <key>` header (never in URL).
    - Sends a `view` frame immediately on connect (clamping `limit <= 500`,
      `bases <= 20`, `keep <= 20`, `prefetch <= 20`).
    - Discards all pre-ack frames until `{"type": "ack", "id": <view_id>}`.
    - Maintains local `rows` state across `snapshot`, `delta` (`upsert`,
      `remove`, `leave`), and `fill` frames.
    - Enforces strict sequence continuity (`seq == last_seq + 1`), reconnecting
      automatically on sequence gaps or transient drops with jittered backoff.
    - Halts immediately and raises `CountroomStreamFatalError` on WebSocket
      close codes `4001` (revoked/expired/daily_quota) and `4009` (evicted by
      a 3rd concurrent socket).
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        url: str = DEFAULT_WS_URL,
        filters: dict[str, Any] | None = None,
        sort: dict[str, Any] | None = None,
        limit: int | None = None,
        group: bool | None = None,
        bases: Sequence[str] | None = None,
        keep: Sequence[str] | None = None,
        prefetch: Sequence[str] | None = None,
        view: dict[str, Any] | None = None,
        reconnect: bool = True,
        backoff_initial: float = 0.5,
        backoff_max: float = 30.0,
        backoff_jitter: float = 0.25,
        ack_timeout: float = 15.0,
        ping_interval: float | None = 20.0,
        ping_timeout: float | None = 20.0,
        max_size: int | None = 8 * 1024 * 1024,
        user_agent: str | None = None,
        connector: Callable[..., Any] | None = None,
        sleep_fn: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        resolved_key = _resolve_api_key(api_key)
        if not resolved_key:
            raise CountroomAuthError(
                "Countroom API key is required for /api/v2/ws "
                "(set COUNTROOM_API_KEY or pass api_key)",
                status_code=401,
                reason="signin",
            )
        if "cr_live_" in url:
            raise ValueError(
                "Never include cr_live_ API keys in WebSocket URL query parameters"
            )

        self._api_key = resolved_key
        self._url = url
        self._base_view: dict[str, Any] = copy.deepcopy(view) if view else {}
        if "prefetch" in self._base_view:
            base_pf = _clamp_prefetch(self._base_view.get("prefetch"))
            if base_pf is not None:
                self._base_view["prefetch"] = base_pf
            else:
                self._base_view.pop("prefetch", None)
        self._filters = copy.deepcopy(filters) if filters is not None else None
        self._sort = copy.deepcopy(sort) if sort is not None else None
        self._limit = limit
        self._group = group
        self._bases = list(bases) if bases is not None else None
        self._keep = list(keep) if keep is not None else None
        self._prefetch_set = prefetch is not None
        self._prefetch = _clamp_prefetch(prefetch)

        self._reconnect = reconnect
        self._backoff_initial = max(0.0, backoff_initial)
        self._backoff_max = max(self._backoff_initial, backoff_max)
        self._backoff_jitter = max(0.0, min(1.0, backoff_jitter))
        self._ack_timeout = ack_timeout
        self._ping_interval = ping_interval
        self._ping_timeout = ping_timeout
        self._max_size = max_size
        self._user_agent = user_agent or SDK_USER_AGENT
        self._connector = connector or ws_connect
        self._sleep = sleep_fn

        self._view_id = 0
        self._pending_ack_id: int | None = None
        self._ack_deadline: float | None = None
        self._last_seq: int | None = None
        self._rows: dict[str, dict[str, Any]] = {}
        self._active_ws: Any = None
        self._closed = False

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(url={self._url!r}, "
            f"last_seq={self._last_seq!r}, rows={len(self._rows)})"
        )

    @property
    def rows(self) -> dict[str, dict[str, Any]]:
        """Shallow copy of the current local opportunity map keyed by row `id`."""
        return dict(self._rows)

    @property
    def last_seq(self) -> int | None:
        """Last applied sequence number, or `None` before the first snapshot."""
        return self._last_seq

    def _next_view_id(self) -> int:
        self._view_id += 1
        return self._view_id

    def _build_view_frame(self, view_id: int) -> dict[str, Any]:
        frame: dict[str, Any] = copy.deepcopy(self._base_view)
        frame["type"] = "view"
        frame["id"] = view_id

        if self._limit is not None:
            raw_limit = self._limit
        else:
            raw_limit = frame.get("limit", MAX_VIEW_LIMIT)
        clamped_limit = max(1, min(int(raw_limit), MAX_VIEW_LIMIT))
        frame["limit"] = clamped_limit

        if self._group is not None:
            frame["group"] = bool(self._group)
        else:
            frame.setdefault("group", False)
        if self._filters is not None:
            frame["filters"] = copy.deepcopy(self._filters)
        if self._sort is not None:
            frame["sort"] = copy.deepcopy(self._sort)
        if self._bases is not None:
            frame["bases"] = list(self._bases)
        if self._keep is not None:
            frame["keep"] = list(self._keep)

        # Enforce server-side API-key clamps client-side as well.
        if isinstance(frame.get("bases"), list):
            frame["bases"] = [
                str(b).strip().upper() for b in frame["bases"] if str(b).strip()
            ][:MAX_VIEW_LIST_ITEMS]
        if isinstance(frame.get("keep"), list):
            frame["keep"] = frame["keep"][:MAX_VIEW_LIST_ITEMS]
        if self._prefetch_set:
            if self._prefetch is not None:
                frame["prefetch"] = list(self._prefetch)
            else:
                frame.pop("prefetch", None)
        elif "prefetch" in frame:
            clamped_pf = _clamp_prefetch(frame.get("prefetch"))
            if clamped_pf is not None:
                frame["prefetch"] = clamped_pf
            else:
                frame.pop("prefetch", None)

        encoded = json.dumps(frame, separators=(",", ":")).encode("utf-8")
        if len(encoded) > MAX_VIEW_FRAME_BYTES:
            raise ValueError(
                f"View frame exceeds 256 KiB limit ({len(encoded)} bytes)"
            )
        return frame

    def _compute_backoff(self, attempt: int) -> float:
        base = min(self._backoff_max, self._backoff_initial * (2**attempt))
        if self._backoff_jitter == 0.0:
            return base
        factor = 1.0 + random.uniform(-self._backoff_jitter, self._backoff_jitter)
        return max(0.0, base * factor)

    async def update_view(
        self,
        *,
        filters: dict[str, Any] | None = None,
        sort: dict[str, Any] | None = None,
        limit: int | None = None,
        group: bool | None = None,
        bases: Sequence[str] | None = None,
        keep: Sequence[str] | None = None,
        prefetch: Sequence[str] | None = None,
    ) -> int:
        """Send an updated `view` frame on the active connection and discard pre-ack frames."""
        if filters is not None:
            self._filters = copy.deepcopy(filters)
        if sort is not None:
            self._sort = copy.deepcopy(sort)
        if limit is not None:
            self._limit = limit
        if group is not None:
            self._group = group
        if bases is not None:
            self._bases = list(bases)
        if keep is not None:
            self._keep = list(keep)
        if prefetch is not None:
            self._prefetch = _clamp_prefetch(prefetch)
            self._prefetch_set = True

        view_id = self._next_view_id()
        frame = self._build_view_frame(view_id)
        if self._active_ws is not None:
            self._pending_ack_id = view_id
            self._ack_deadline = asyncio.get_running_loop().time() + self._ack_timeout
            await self._active_ws.send(json.dumps(frame, separators=(",", ":")))
        return view_id

    async def close(self) -> None:
        """Stop reconnecting and close any active WebSocket connection."""
        self._closed = True
        ws = self._active_ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass

    async def __aenter__(self) -> CountroomStream:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    def __aiter__(self) -> AsyncIterator[StreamEvent]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[StreamEvent]:
        attempt = 0
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "User-Agent": self._user_agent,
        }

        while not self._closed:
            ws = None
            try:
                async with self._connector(
                    self._url,
                    additional_headers=headers,
                    ping_interval=self._ping_interval,
                    ping_timeout=self._ping_timeout,
                    max_size=self._max_size,
                ) as ws:
                    self._active_ws = ws
                    view_id = self._next_view_id()
                    frame = self._build_view_frame(view_id)
                    self._pending_ack_id = view_id
                    self._ack_deadline = (
                        asyncio.get_running_loop().time() + self._ack_timeout
                    )
                    self._last_seq = None
                    self._rows = {}

                    await ws.send(json.dumps(frame, separators=(",", ":")))

                    while not self._closed:
                        if self._pending_ack_id is not None:
                            remaining = (
                                (self._ack_deadline or 0.0)
                                - asyncio.get_running_loop().time()
                            )
                            if remaining <= 0:
                                raise asyncio.TimeoutError(
                                    f"Timed out waiting for ack id={self._pending_ack_id}"
                                )
                            raw_frame = await asyncio.wait_for(
                                ws.recv(), timeout=remaining
                            )
                        else:
                            raw_frame = await ws.recv()

                        if isinstance(raw_frame, bytes):
                            raw_text = raw_frame.decode("utf-8", errors="replace")
                        else:
                            raw_text = str(raw_frame)

                        try:
                            msg = json.loads(raw_text)
                        except ValueError:
                            continue
                        if not isinstance(msg, dict):
                            continue

                        msg_type = msg.get("type")

                        # Discard all frames until the matching ack arrives.
                        if self._pending_ack_id is not None:
                            if (
                                msg_type == "ack"
                                and msg.get("id") == self._pending_ack_id
                            ):
                                self._pending_ack_id = None
                                self._ack_deadline = None
                                self._last_seq = None
                                self._rows = {}
                            continue

                        if msg_type == "snapshot":
                            seq_val = msg.get("seq")
                            new_rows: dict[str, dict[str, Any]] = {}
                            for row in msg.get("rows") or ():
                                if isinstance(row, dict) and row.get("id") is not None:
                                    new_rows[str(row["id"])] = row
                            self._rows = new_rows
                            self._last_seq = int(seq_val) if seq_val is not None else None
                            attempt = 0
                            yield StreamEvent(
                                kind="snapshot",
                                seq=self._last_seq,
                                ts=msg.get("ts"),
                                rows=dict(self._rows),
                                matching=msg.get("matching"),
                                total=msg.get("total"),
                                raw=msg,
                            )
                        elif msg_type == "delta":
                            seq_val = msg.get("seq")
                            if (
                                self._last_seq is None
                                or seq_val is None
                                or int(seq_val) != self._last_seq + 1
                            ):
                                raise _SequenceGapError(
                                    None if self._last_seq is None else self._last_seq + 1,
                                    seq_val,
                                )
                            self._last_seq = int(seq_val)

                            for row in msg.get("upsert") or ():
                                if isinstance(row, dict) and row.get("id") is not None:
                                    self._rows[str(row["id"])] = row
                            for row_id in msg.get("remove") or ():
                                self._rows.pop(str(row_id), None)
                            for row_id in msg.get("leave") or ():
                                self._rows.pop(str(row_id), None)

                            yield StreamEvent(
                                kind="delta",
                                seq=self._last_seq,
                                ts=msg.get("ts"),
                                rows=dict(self._rows),
                                matching=msg.get("matching"),
                                total=msg.get("total"),
                                raw=msg,
                            )
                        elif msg_type == "fill":
                            for row in msg.get("rows") or ():
                                if isinstance(row, dict) and row.get("id") is not None:
                                    self._rows[str(row["id"])] = row
                            yield StreamEvent(
                                kind="fill",
                                seq=self._last_seq,
                                ts=msg.get("ts"),
                                rows=dict(self._rows),
                                matching=msg.get("matching"),
                                total=msg.get("total"),
                                raw=msg,
                            )

            except asyncio.CancelledError:
                raise
            except (
                CountroomAuthError,
                CountroomScopeError,
                CountroomQuotaError,
                CountroomStreamFatalError,
            ):
                raise
            except InvalidStatus as exc:
                mapped = _map_handshake_error(exc)
                if mapped is not None:
                    raise mapped from exc
                if self._closed or not self._reconnect:
                    raise CountroomError(str(exc)) from exc
            except ConnectionClosed as exc:
                code, reason = _extract_close_info(exc, ws)
                if code in FATAL_CLOSE_CODES:
                    raise CountroomStreamFatalError(code, reason) from exc
                if self._closed:
                    break
                if not self._reconnect:
                    raise CountroomError(
                        f"WebSocket closed (code={code}): {reason or 'connection closed'}",
                        status_code=code,
                        reason=reason or None,
                    ) from exc
            except _SequenceGapError as exc:
                if self._closed:
                    break
                if not self._reconnect:
                    raise CountroomError(str(exc)) from exc
            except (OSError, asyncio.TimeoutError) as exc:
                if self._closed:
                    break
                if not self._reconnect:
                    raise CountroomError(str(exc)) from exc
            except Exception as exc:
                # Support custom mock close exceptions carrying fatal close codes.
                code, reason = _extract_close_info(exc, ws)
                if code in FATAL_CLOSE_CODES:
                    raise CountroomStreamFatalError(code, reason) from exc
                raise
            finally:
                self._active_ws = None
                self._pending_ack_id = None
                self._ack_deadline = None

            if self._closed:
                break

            # Also check close_code on clean socket exit (e.g., server closed cleanly).
            code, reason = _extract_close_info(None, ws)
            if code in FATAL_CLOSE_CODES:
                raise CountroomStreamFatalError(code, reason)

            if not self._reconnect:
                break

            delay = self._compute_backoff(attempt)
            attempt += 1
            if delay > 0:
                await self._sleep(delay)
