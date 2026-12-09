"""Official Python SDK for the Countroom Market Data & Arbitrage API."""

from .client import AsyncCountroomClient, CountroomClient
from .exceptions import (
    CountroomAuthError,
    CountroomError,
    CountroomQuotaError,
    CountroomRateLimitError,
    CountroomScopeError,
    CountroomStreamFatalError,
)
from .stream import CountroomStream, StreamEvent
from .utils import BLOCKING_FLAGS, is_clean_opportunity, parse_decimal

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "AsyncCountroomClient",
    "BLOCKING_FLAGS",
    "CountroomAuthError",
    "CountroomClient",
    "CountroomError",
    "CountroomQuotaError",
    "CountroomRateLimitError",
    "CountroomScopeError",
    "CountroomStream",
    "CountroomStreamFatalError",
    "StreamEvent",
    "is_clean_opportunity",
    "parse_decimal",
]
