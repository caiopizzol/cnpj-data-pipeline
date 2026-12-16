"""Generated inputs exercise normalization and typed output at their boundaries."""

from datetime import date
from string import ascii_uppercase, digits

import polars as pl
from hypothesis import given, settings
from hypothesis import strategies as st

from processor import apply_typed_casts, transform, validate
from scripts.data_quality_report import cnpj_expected_dv


@settings(deadline=None)
@given(st.text(ascii_uppercase + digits, min_size=12, max_size=12))
def test_formatted_alphanumeric_identifier_preserves_root(stem: str) -> None:
    check = cnpj_expected_dv(stem)
    assert len(check) == 2 and check.isascii() and check.isdigit()
    formatted = f" {stem[:2]}.{stem[2:5]}.{stem[5:8]}/{stem[8:]}-{check} "
    frame = pl.DataFrame({"cnpj": [formatted.lower(), stem + check]})
    result = transform(frame, "REGIMETRIBUTARIOCSV")
    assert result.rows() == [(stem + check, stem[:8])] * 2


@settings(deadline=None)
@given(st.integers(min_value=-(10**12), max_value=10**12))
def test_brazilian_currency_converts_cents_and_rejects_negative_values(cents: int) -> None:
    whole, fraction = divmod(abs(cents), 100)
    amount = f"{whole:,}".replace(",", ".") + f",{fraction:02}"
    value = "-" + amount if cents < 0 else amount
    frame = transform(pl.DataFrame({"capital_social": [value]}), "EMPRECSV")
    result = apply_typed_casts(frame, "EMPRECSV")
    assert result.rows() == [(None if cents < 0 else cents / 100,)]


@settings(deadline=None)
@given(st.dates(min_value=date(1800, 1, 1), max_value=date(2200, 12, 31)))
def test_only_exclusion_dates_may_be_in_the_future(day: date) -> None:
    value = day.strftime("%Y%m%d")
    frame = pl.DataFrame({"data_opcao_pelo_mei": [value], "data_exclusao_do_mei": [value]})
    result = apply_typed_casts(validate(frame, "SIMPLESCSV"), "SIMPLESCSV")
    eligible = day if day.year >= 1900 else None
    assert result.rows() == [(eligible if day <= date.today() else None, eligible)]
