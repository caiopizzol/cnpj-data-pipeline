"""Observe monthly field changes through the same path used for both destinations."""

import csv
from collections import Counter
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from file_types import COLUMNS
from processor import process_file
from tests.expect import Expect, csv_text, pretty


def load(
    tmp_path: Path,
    kind: str,
    rows: list[dict[str, str]],
    changes: Counter[str] | None,
    *,
    typed: bool = False,
    as_of: date = date(2024, 2, 29),
) -> pl.DataFrame:
    source = tmp_path / f"{kind}.csv"
    with source.open("w", encoding="latin1", newline="") as output:
        csv.DictWriter(output, fieldnames=COLUMNS[kind], delimiter=";").writerows(rows)
    return pl.concat(
        [batch for batch, _, _ in process_file(source, batch_size=2, typed=typed, as_of=as_of, changes=changes)]
    )


@pytest.mark.parametrize("typed", [True, False])
def test_dates_use_snapshot_cutoff_but_allow_scheduled_exclusions(tmp_path: Path, typed: bool, expect: Expect) -> None:
    values = ["0", "00000000", "", "20230229", "18991231", "19000101", "20240229", "20240301"]
    rows = [
        {
            "data_opcao_pelo_simples": value,
            "data_exclusao_do_simples": "20241231",
            "data_exclusao_do_mei": "20250101",
        }
        for value in values
    ]
    changes: Counter[str] = Counter()
    result = load(tmp_path, "SIMPLESCSV", rows, changes, typed=typed)
    mode = "typed" if typed else "strings"
    expect(
        f"csv/cutoff-{mode}",
        "As of 2024-02-29\n" + csv_text(tmp_path / "SIMPLESCSV.csv", result, typed) + pretty(changes),
    )
    for field in ("data_exclusao_do_simples", "data_exclusao_do_mei"):
        assert result[field].null_count() == 0
    assert result.equals(load(tmp_path, "SIMPLESCSV", rows, None, typed=typed))
    later = load(tmp_path, "SIMPLESCSV", rows, None, as_of=date(2024, 3, 31))
    assert later["data_opcao_pelo_simples"][-1] == "20240301"


@pytest.mark.parametrize("typed", [True, False])
def test_capital_normalization_excludes_negative_and_unchanged_values(
    tmp_path: Path, typed: bool, expect: Expect
) -> None:
    rows = [{"capital_social": value} for value in ("123", "1.234,56", "-2,00", "", "x")]
    changes: Counter[str] = Counter()
    result = load(tmp_path, "EMPRECSV", rows, changes, typed=typed)
    mode = "typed" if typed else "strings"
    expect(
        f"csv/capital-{mode}",
        "As of 2024-02-29\n" + csv_text(tmp_path / "EMPRECSV.csv", result, typed) + pretty(changes),
    )


@pytest.mark.parametrize("typed", [True, False])
def test_padding_warnings_and_typed_cast_loss_are_separate(tmp_path: Path, expect: Expect, typed: bool) -> None:
    rows = [
        {"cep": "1234567", "pais": "1", "uf": "SP", "identificador_matriz_filial": "1"},
        {"cep": "01234567", "pais": "001", "uf": "EX", "identificador_matriz_filial": "9"},
        {"cep": "abc", "pais": "11", "uf": "XX", "identificador_matriz_filial": "9999999999"},
        {},
    ]
    changes: Counter[str] = Counter()
    result = load(tmp_path, "ESTABELE", rows, changes, typed=typed)
    mode = "typed" if typed else "strings"
    expect(
        f"csv/padding-{mode}",
        "As of 2024-02-29\n" + csv_text(tmp_path / "ESTABELE.csv", result, typed) + pretty(changes),
    )


@pytest.mark.parametrize("typed", [True, False])
def test_partner_replacement_counts_only_missing_ids_and_accumulates(
    tmp_path: Path, expect: Expect, typed: bool
) -> None:
    changes: Counter[str] = Counter()
    rows = [
        {"cnpj_basico": "00000001", "identificador_de_socio": "2", "data_entrada_sociedade": "20240229"},
        {"cnpj_basico": "00000002", "identificador_de_socio": "3", "cnpj_cpf_do_socio": "00000000000000"},
    ]
    result = load(tmp_path, "SOCIOCSV", rows, changes, typed=typed)
    mode = "typed" if typed else "strings"
    expect(
        f"csv/partners-{mode}",
        "As of 2024-02-29\n" + csv_text(tmp_path / "SOCIOCSV.csv", result, typed) + pretty(changes),
    )
    assert load(tmp_path, "SOCIOCSV", rows, changes, typed=typed).equals(result)
    assert dict(changes) == {"cnpj_cpf_do_socio.missing": 2}


def test_clean_fields_produce_no_changes(tmp_path: Path) -> None:
    changes: Counter[str] = Counter()
    load(tmp_path, "SIMPLESCSV", [{"opcao_pelo_mei": "N", "data_opcao_pelo_mei": "20240229"}], changes, typed=True)
    assert not changes


@pytest.mark.parametrize("typed", [True, False])
def test_noncanonical_date_cannot_bypass_cutoff(tmp_path: Path, typed: bool) -> None:
    changes: Counter[str] = Counter()
    rows = [{"data_opcao_pelo_simples": "2024 3 1"}, {"data_opcao_pelo_simples": "2024021"}]
    result = load(tmp_path, "SIMPLESCSV", rows, changes, typed=typed)
    assert result["data_opcao_pelo_simples"].null_count() == 2
    assert changes == {"data_opcao_pelo_simples.invalid_date": 2}
