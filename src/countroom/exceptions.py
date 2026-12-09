"""Exception hierarchy for the Countroom SDK."""

from __future__ import annotations


class CountroomError(Exception):
    """Base exception for all Countroom API and WebSocket errors."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        reason: str | None = None,
        response_text: str | None = None,
    ) -> None:
        self.message = message
        self.status_code = status_code
        self.reason = reason
        self.response_text = response_text
        super().__init__(self._format_message())

    def _format_message(self) -> str:
        prefix_parts: list[str] = []
        if self.status_code is not None:
            prefix_parts.append(str(self.status_code))
        if self.reason:
            prefix_parts.append(self.reason)
        if prefix_parts:
            return f"[{' '.join(prefix_parts)}] {self.message}"
        return self.message


class CountroomAuthError(CountroomError):
    """Raised on HTTP 401/402 authentication, revocation, or subscription errors."""


class CountroomScopeError(CountroomError):
    """Raised on HTTP 403 (`key_scope`) when a route is outside the API key allowlist."""


class CountroomRateLimitError(CountroomError):
    """Raised on HTTP 429 rate limits (`key_rate`, `key_history_rate`, `rotate_rate`)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = 429,
        reason: str | None = None,
        retry_after: float | None = None,
        response_text: str | None = None,
    ) -> None:
        self.retry_after = retry_after
        super().__init__(
            message,
            status_code=status_code,
            reason=reason,
            response_text=response_text,
        )


class CountroomQuotaError(CountroomError):
    """Raised immediately on HTTP 429 hard quota refusals (`daily_quota`, `key_ip_limit`)."""


class CountroomStreamFatalError(CountroomError):
    """Raised immediately on fatal `/api/v2/ws` close codes `4001` or `4009`.

    - `4001`: key revoked, expired, subscription ended, or daily transfer quota exceeded.
    - `4009`: evicted by a newer socket (limit is 2 concurrent sockets per key).

    Callers MUST NOT blindly reconnect in a loop when this error is raised.
    """

    def __init__(
        self,
        code: int,
        close_reason: str = "",
        message: str | None = None,
    ) -> None:
        self.code = code
        self.close_reason = close_reason
        default_msg = (
            f"WebSocket closed with fatal code {code}"
            + (f": {close_reason}" if close_reason else "")
        )
        super().__init__(
            message or default_msg,
            status_code=code,
            reason=close_reason or f"ws_{code}",
        )
