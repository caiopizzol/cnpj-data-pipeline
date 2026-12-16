"""Tests for scripts/data_quality_report.py."""

import argparse
from unittest.mock import MagicMock, Mock

import pytest
from psycopg2.extensions import connection
from psycopg2.extensions import cursor as pg_cursor

from scripts import data_quality_report as report_module
from scripts.data_quality_report import cnpj_expected_dv, format_report, sample_pct
from tests.mocks import mock_member


def _base_measurements(enriched_orphans: report_module.EnrichedMeasurement) -> report_module.Measurements:
    """Minimal measurement dict for format_report, parameterized on the
    enriched-coverage section under test."""
    return {
        "cnpj_check_digits": {"total": 0, "valid": 0, "invalid": 0, "examples": [], "scan_mode": "sample 0.1%"},
        "orphan_fks": [{"label": "estabelecimentos.pais ∉ paises", "orphans": 3}],
        "enriched_orphans": enriched_orphans,
        "exterior_uf": {"total": 10, "exterior": 1},
        "capital_sentinel": {"total": 10, "sentinel": 0, "nulls": 0},
        "representante_sentinel": {"total": 10, "sentinel": 0},
        "cep_validity": {"total": 10, "nulls": 0, "zero_sentinel": 0, "malformed": 0},
    }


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


class TestFormatReportEnrichedSection:
    """Render-level coverage for the enriched-domain coverage section."""

    def test_renders_monthly_vs_enriched_table(self) -> None:
        report = format_report(
            _base_measurements(
                {
                    "available": True,
                    "rows": [
                        {
                            "label": "estabelecimentos.motivo_situacao_cadastral",
                            "monthly_orphans": 5,
                            "enriched_orphans": 1,
                        }
                    ],
                }
            ),
            scope={"scope_str": "Bernoulli sample 0.1%"},
        )
        assert "## Enriched-domain coverage" in report
        assert "Monthly orphans" in report and "After enrichment" in report
        assert "estabelecimentos.motivo_situacao_cadastral" in report

    def test_renders_unavailable_note(self) -> None:
        report = format_report(
            _base_measurements({"available": False, "rows": []}),
            scope={"scope_str": "Bernoulli sample 0.1%"},
        )
        assert "## Enriched-domain coverage" in report
        assert "reference_domains_enriched.sql" in report


@pytest.mark.parametrize(
    "argv,expected_sample,expected_scope",
    [
        ([], 0.1, "Check digits: Bernoulli sample 0.1%; other measurements: full table scans"),
        (["--sample-pct", "0.5"], 0.5, "Check digits: Bernoulli sample 0.5%; other measurements: full table scans"),
        (["--full"], None, "full table scan"),
    ],
)
def test_cli_report_scope_matches_measurement_sampling(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    expected_sample: float | None,
    expected_scope: str,
) -> None:
    """The printed scope distinguishes check-digit sampling from full-table measurements."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://unused/test")
    conn = Mock(spec_set=connection)
    monkeypatch.setattr(report_module.psycopg2, "connect", Mock(return_value=conn))
    measurements = _base_measurements({"available": False, "rows": []})
    measure_digits = Mock(return_value=measurements["cnpj_check_digits"])
    monkeypatch.setattr(report_module, "measure_cnpj_check_digits", measure_digits)
    full_table_measurements: dict[str, Mock] = {}
    for name in (
        "orphan_fks",
        "enriched_orphans",
        "exterior_uf",
        "capital_sentinel",
        "representante_sentinel",
        "cep_validity",
    ):
        measurement = Mock(return_value=measurements[name])
        monkeypatch.setattr(report_module, f"measure_{name}", measurement)
        full_table_measurements[name] = measurement

    assert report_module.main(argv) == 0

    assert f"Scope: {expected_scope}\n" in capsys.readouterr().out
    measure_digits.assert_called_once_with(conn, sample_pct=expected_sample)
    for measurement in full_table_measurements.values():
        measurement.assert_called_once_with(conn)
    mock_member(conn, "close").assert_called_once_with()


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
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert report_module.main([]) == 1
    assert capsys.readouterr().err == "DATABASE_URL not set\n"
