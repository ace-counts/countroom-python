"""Shared pytest configuration for Countroom SDK tests."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _clean_countroom_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ensure ambient COUNTROOM_API_KEY never leaks into offline unit tests."""
    monkeypatch.delenv("COUNTROOM_API_KEY", raising=False)
