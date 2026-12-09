"""Unit tests for data-safety helpers in `countroom.utils`."""

from __future__ import annotations

from decimal import Decimal
import math

import pytest

from countroom import BLOCKING_FLAGS, is_clean_opportunity, parse_decimal


class TestParseDecimal:
    def test_exact_decimal_strings(self) -> None:
        assert parse_decimal("67234.50") == Decimal("67234.50")
        assert parse_decimal("0.0000123400") == Decimal("0.0000123400")
        assert parse_decimal("-0.00025") == Decimal("-0.00025")
        assert parse_decimal(" 123.456 ") == Decimal("123.456")
        assert parse_decimal("1e-6") == Decimal("1E-6")

    def test_explicit_zero_is_zero(self) -> None:
        assert parse_decimal("0") == Decimal("0")
        assert parse_decimal("0.00") == Decimal("0.00")
        assert parse_decimal(0) == Decimal("0")
        assert parse_decimal(0.0) == Decimal("0.0")

    def test_strict_none_preservation_never_zero(self) -> None:
        assert parse_decimal(None) is None
        assert parse_decimal("") is None
        assert parse_decimal("   ") is None
        assert parse_decimal("\t\n") is None
        assert parse_decimal(math.nan) is None
        assert parse_decimal(math.inf) is None
        assert parse_decimal(-math.inf) is None
        assert parse_decimal(Decimal("NaN")) is None
        assert parse_decimal(Decimal("Infinity")) is None

    def test_numeric_types(self) -> None:
        assert parse_decimal(Decimal("42.10")) == Decimal("42.10")
        assert parse_decimal(100) == Decimal("100")
        assert parse_decimal(0.001) == Decimal("0.001")

    def test_invalid_inputs_raise(self) -> None:
        with pytest.raises(ValueError):
            parse_decimal(True)
        with pytest.raises(ValueError):
            parse_decimal(False)
        with pytest.raises(ValueError):
            parse_decimal("not-a-number")
        with pytest.raises(TypeError):
            parse_decimal(["1.23"])


class TestIsCleanOpportunity:
    def test_blocking_flags_match_contract(self) -> None:
        assert BLOCKING_FLAGS == frozenset(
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

    def test_clean_rows_return_true(self) -> None:
        assert is_clean_opportunity({"id": "1", "flags": [], "identity": {"verdict": "same"}}) is True
        assert is_clean_opportunity({"id": "2", "identity": {"verdict": "unknown"}}) is True
        assert is_clean_opportunity({"id": "3"}) is True
        assert is_clean_opportunity({"id": "4", "flags": ["informational_only"]}) is True

    @pytest.mark.parametrize("flag", sorted(BLOCKING_FLAGS))
    def test_every_blocking_flag_rejects_opportunity(self, flag: str) -> None:
        row = {
            "id": f"row-{flag}",
            "flags": [flag],
            "identity": {"verdict": "same"},
        }
        assert is_clean_opportunity(row) is False

    def test_identity_verdict_different_rejects_even_without_flags(self) -> None:
        row = {
            "id": "mismatch",
            "flags": [],
            "identity": {"verdict": "different", "by": "contract"},
        }
        assert is_clean_opportunity(row) is False

    def test_combined_blocking_flag_and_different_identity(self) -> None:
        row = {
            "id": "both",
            "flags": ["stale", "coin_mismatch"],
            "identity": {"verdict": "different"},
        }
        assert is_clean_opportunity(row) is False
