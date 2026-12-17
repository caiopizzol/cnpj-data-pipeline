"""Reconcile archive rows, staged keys and committed filings through the CLI."""

from pathlib import Path
from threading import Event
from typing import TypedDict

import msgspec
import pytest

from config import Config
from database import Database
from main import main


class Archive(TypedDict):
    sha256: str
    members: dict[str, object]


class Evidence(TypedDict):
    status: str
    release: str
    archives: dict[str, Archive]
    rows: int
    filings: int


@pytest.fixture
def source_files() -> dict[str, dict[str, str]]:
    header = "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
    mixed = header + "2024,00000001000100,0,LUCRO REAL/ARBITRADO,3\n"
    return {
        "entidades-lucro-real.zip": {"Lucro Real.csv": mixed},
        "entidades-lucro-arbitrado.zip": {"Lucro Arbitrado.csv": mixed},
        "entidades-lucro-presumido.zip": {"Lucro Presumido.csv": header + "2023,00000002000100,0,LUCRO PRESUMIDO,1\n"},
        "entidades-imunes-e-isentas.zip": {
            "Imunes e Isentas.csv": (
                "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|cod_tipo_entidade|tipo_entidade|"
                "sit_especial|cnae|cod_nat|f0000_ano\n"
                "00000003000100||0|0101|0601|IMUNE||||||2025\n"
                "00000003000100||0|0602|1231|IMUNE||||||2025\n"
            )
        },
    }


def test_committed_ecf_evidence(
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url, _, downloads = source_server
    report = tmp_path / "observed.json"
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--ecf", "--ecf-report", str(report)])
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url + "/2024-01",
        ecf_share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        process_workers=2,
        retry_attempts=1,
    )
    main(cfg)
    evidence = msgspec.json.decode(report.read_bytes(), type=Evidence)
    assert evidence["status"] == "loaded"
    assert len(evidence["archives"]) == 4
    assert set(evidence["archives"]) == empty_db.get_processed_files(evidence["release"])
    exempt = evidence["archives"]["entidades-imunes-e-isentas.zip"]
    assert exempt["members"] == {"Imunes e Isentas.csv": {"years": {"2025": 2}, "staged_rows": 1}}
    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT count(*), sum(quantidade_de_escrituracoes) FROM regimes_tributarios")
        assert cur.fetchone() == (evidence["rows"], evidence["filings"]) == (3, 6)

    downloads.clear()
    main(cfg)
    assert not downloads
    assert msgspec.json.decode(report.read_bytes(), type=dict[str, object]) == {
        "version": 1,
        "release": evidence["release"],
        "status": "unchanged",
    }


def test_invalid_filing_total_rolls_back_publication(test_db: Database) -> None:
    with test_db.connect().cursor() as cur:
        cur.execute("SELECT sum(quantidade_de_escrituracoes) FROM regimes_tributarios")
        previous = cur.fetchone()
        with (
            pytest.raises(RuntimeError, match="Invalid published ECF totals"),
            test_db.ecf_snapshot("ecf", "ecf@new", ["new.zip"], replace=True, report=True),
        ):
            cur.execute("INSERT INTO ecf_stage SELECT * FROM regimes_tributarios")
            cur.execute("UPDATE ecf_stage SET quantidade_de_escrituracoes = 0")
        cur.execute("SELECT sum(quantidade_de_escrituracoes) FROM regimes_tributarios")
        assert cur.fetchone() == previous
    assert not test_db.get_processed_files("ecf@new")
