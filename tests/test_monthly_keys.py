"""Primary-key counts must survive file boundaries and concurrent loading."""

import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import polars as pl
import pytest

import monthly_keys
from monthly_keys import MonthlyKeys


def test_repeated_and_divergent_rows_across_batches() -> None:
    first = pl.DataFrame({"cnpj_basico": ["01", "02", "02"], "porte": ["A", "B", "B"]})
    second = pl.DataFrame({"porte": ["A", "C", "D"], "cnpj_basico": ["01", "02", "02"]})
    for batches in ((first, second), (second, first)):
        with MonthlyKeys() as keys:
            assert keys.summary() == {}
            for batch in batches:
                keys.observe("empresas", batch)
            assert keys.summary()["empresas"] == {"distinct_keys": 2, "duplicate_rows": 4, "conflicting_keys": 1}


def test_composite_key_requires_every_component() -> None:
    frame = pl.DataFrame(
        {
            "cnpj_basico": ["01", "01", "02", "01", "01"],
            "cnpj_ordem": ["01", "01", "01", "02", "01"],
            "cnpj_dv": ["12", "13", "12", "12", "12"],
            "uf": ["SP", "RJ", "PR", "SP", "RJ"],
        }
    )
    with MonthlyKeys() as keys:
        keys.observe("estabelecimentos", frame.head(3))
        keys.observe("estabelecimentos", frame.tail(2))
        assert keys.summary()["estabelecimentos"] == {"distinct_keys": 4, "duplicate_rows": 1, "conflicting_keys": 1}


def test_concurrent_archives_and_compaction(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(monthly_keys, "_MAX_RUNS", 4)
    monkeypatch.setattr(monthly_keys, "_RUN_ROWS", 3)
    monkeypatch.setattr(monthly_keys, "_ENCODING_ROWS", 2)
    repeated = pl.DataFrame({"socio_id": ["a"] * 8, "cnpj_basico": ["01"] * 8})
    changed = pl.DataFrame({"socio_id": ["a", "b"], "cnpj_basico": ["02", "01"]})
    with MonthlyKeys() as keys:
        with ThreadPoolExecutor(max_workers=4) as pool:
            jobs = [pool.submit(keys.observe, "socios", frame) for frame in [repeated, changed] * 5]
            for job in jobs:
                job.result()
        assert keys.summary()["socios"] == {"distinct_keys": 2, "duplicate_rows": 48, "conflicting_keys": 1}
        keys.observe("socios", repeated)
        assert keys.summary()["socios"]["duplicate_rows"] == 56


def test_lookup_keys_are_scoped_per_table_and_distinguish_nulls() -> None:
    lookups = ("cnaes", "motivos", "municipios", "naturezas_juridicas", "paises", "qualificacoes_socios")
    with MonthlyKeys() as keys:
        for table in lookups:
            keys.observe(table, pl.DataFrame({"codigo": ["1", "1"], "descricao": [None, ""]}))
        keys.observe("dados_simples", pl.DataFrame(schema={"cnpj_basico": pl.String}))
        counts = keys.summary()
        for table in lookups:
            assert counts[table] == {"distinct_keys": 1, "duplicate_rows": 1, "conflicting_keys": 1}
        assert counts["dados_simples"] == {"distinct_keys": 0, "duplicate_rows": 0, "conflicting_keys": 0}


def test_cleanup_on_failure_and_no_unhashed_values(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    with pytest.raises(ValueError, match="monthly table"), MonthlyKeys() as keys:
        frame = pl.DataFrame({"cnpj_basico": ["00000001"], "descricao": ["private data"]})
        keys.observe("empresas", frame)
        files = [p for p in tmp_path.rglob("*") if p.is_file()]
        assert files
        for file in files:
            assert b"00000001" not in file.read_bytes()
            assert b"private data" not in file.read_bytes()
        keys.observe("regimes_tributarios", frame)
    assert not list(tmp_path.iterdir())


def test_nonfinite_typed_values_do_not_collapse_to_null() -> None:
    frame = pl.DataFrame({"cnpj_basico": ["01", "01", "02", "02"], "capital_social": [None, float("nan"), 1.0, 1.0]})
    with MonthlyKeys() as keys:
        keys.observe("empresas", frame)
        assert keys.summary()["empresas"] == {"distinct_keys": 2, "duplicate_rows": 2, "conflicting_keys": 1}


def test_truncated_temporary_run_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    with MonthlyKeys() as keys:
        keys.observe("dados_simples", pl.DataFrame({"cnpj_basico": ["01"]}))
        path = next(p for p in tmp_path.rglob("*") if p.is_file())
        path.write_bytes(path.read_bytes()[:-1])
        with pytest.raises(ValueError, match="Truncated"):
            keys.summary()
    assert not list(tmp_path.iterdir())


def test_missing_complete_record_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    with MonthlyKeys() as keys:
        keys.observe("dados_simples", pl.DataFrame({"cnpj_basico": ["01", "01"]}))
        path = next(p for p in tmp_path.rglob("*") if p.is_file())
        data = path.read_bytes()
        path.write_bytes(data[: len(data) // 2])
        with pytest.raises(ValueError, match="Truncated"):
            keys.summary()


def test_duplicate_locations_survive_compaction_and_preserve_variants(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(monthly_keys, "_MAX_RUNS", 4)
    monkeypatch.setattr(monthly_keys, "_RUN_ROWS", 2)
    records: dict[tuple[str, int], int] = {}

    def locate(table: str, group: int, variant: int, archive: str, member: str, record: int) -> None:
        assert table == "cnaes" and group == 1 and archive == "Cnaes.zip"
        records[member, record] = variant

    with MonthlyKeys(locate) as keys:
        for member in ("first", "second"):
            batch = pl.DataFrame({"codigo": ["01"] * 9, "descricao": ["a", "b", "c"] * 3})
            keys.observe("cnaes", batch, 5, archive="Cnaes.zip", member=member)
        assert keys.summary()["cnaes"] == {"distinct_keys": 1, "duplicate_rows": 17, "conflicting_keys": 1}
    assert set(records.values()) == {1, 2, 3}
    assert len(records) == 18
    for n in range(5, 14):
        assert records["first", n] == records["second", n] == records["first", 5 + (n - 5) % 3]
