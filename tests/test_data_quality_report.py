"""Tests for scripts/data_quality_report.py."""

import argparse
from unittest.mock import MagicMock

import pytest
from psycopg2.extensions import connection
from psycopg2.extensions import cursor as pg_cursor

from scripts import data_quality_report as report_module
from scripts.data_quality_report import cnpj_expected_dv, sample_pct
from tests.expect import Expect, transcript
from tests.mocks import mock_member


class TestCnpjExpectedDV:
    """The check-digit algorithm is deterministic and well-known. Test
    against published real CNPJs whose check digits are public knowledge.
    """

    @pytest.mark.parametrize(
        "first_12,expected",
        [
            ("000000000001", "91"),
            ("330001670001", "01"),
            ("003944600058", "87"),
        ],
    )
    def test_known_real_cnpjs(self, first_12: str, expected: str) -> None:
        assert cnpj_expected_dv(first_12) == expected

    def test_alphanumeric_official_example(self) -> None:
        assert cnpj_expected_dv("12ABC34501DE") == "35"

    def test_rejects_lowercase_and_symbols(self) -> None:
        with pytest.raises(ValueError):
            cnpj_expected_dv("0000000000a1")
        with pytest.raises(ValueError):
            cnpj_expected_dv("000000000.01")

    def test_rejects_wrong_length(self) -> None:
        with pytest.raises(ValueError, match="expected 12 alphanumeric.*12345"):
            cnpj_expected_dv("12345")
        with pytest.raises(ValueError):
            cnpj_expected_dv("00000000000012")

    @pytest.mark.parametrize(
        "stem,expected",
        [
            ("000000000000", "00"),
            ("000000000006", "04"),
            ("000000000018", "30"),
        ],
    )
    def test_zero_digits_for_remainders_zero_and_one(self, stem: str, expected: str) -> None:
        """Synthetic stems exercise both zero-DV boundaries for each digit."""
        assert cnpj_expected_dv(stem) == expected


class TestSamplePct:
    def test_accepts_positive_percentage_up_to_100(self) -> None:
        assert sample_pct("0.1") == 0.1
        assert sample_pct("100") == 100.0

    @pytest.mark.parametrize("value", ["0", "-1", "101", "nan", "inf", "abc"])
    def test_rejects_invalid_percentages(self, value: str) -> None:
        with pytest.raises(argparse.ArgumentTypeError):
            sample_pct(value)


@pytest.mark.parametrize(
    "row, message",
    [(None, "Count query returned no row"), ((), "Expected an integer"), (("42",), "Expected an integer")],
)
def test_invalid_count_query_result_fails(row: tuple[object, ...] | None, message: str) -> None:
    conn = MagicMock(spec_set=connection)
    cursor = MagicMock(spec_set=pg_cursor)
    mock_member(cursor, "fetchone").return_value = row
    context = MagicMock()
    context.__enter__ = MagicMock(return_value=cursor)
    mock_member(conn, "cursor").return_value = context
    with pytest.raises(RuntimeError, match=message):
        report_module.measure_exterior_uf(conn)


def test_check_digits_distinguishes_invalid_text_and_wrong_column_types() -> None:
    conn = MagicMock(spec_set=connection)
    cursor = MagicMock(spec_set=pg_cursor)
    context = MagicMock()
    context.__enter__ = MagicMock(return_value=cursor)
    mock_member(conn, "cursor").return_value = context
    cursor.__iter__ = MagicMock(return_value=iter([("00000000", "0001", "91"), ("bad", "0001", "91")]))
    result = report_module.measure_cnpj_check_digits(conn)
    assert result["total"] == 2
    assert result["valid"] == result["invalid"] == 1
    assert result["examples"][0]["expected"] == "<malformed-input>"

    cursor.__iter__ = MagicMock(return_value=iter([("00000000", "0001", None)]))
    with pytest.raises(ValueError, match="Expected text"):
        report_module.measure_cnpj_check_digits(conn)


def test_missing_database_url_reports_to_stderr(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], expect: Expect
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    status = report_module.main([])
    streams = capsys.readouterr()
    expect("quality/no-database", transcript("data_quality_report.py", status, streams.out, streams.err))
