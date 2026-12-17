"""Reconcile monthly changes before PostgreSQL upsert and Parquet publication."""

from datetime import date
from pathlib import Path
from threading import Event
from typing import TypedDict
from unittest.mock import Mock

import msgspec
import polars as pl
import pytest

from config import Config, OutputFormat
from database import Database
from main import main


class Member(TypedDict):
    rows: int
    changes: dict[str, int]


class Archive(TypedDict):
    sha256: str
    members: dict[str, Member]


class Report(TypedDict):
    version: int
    month: str
    status: str
    as_of: str
    archives: dict[str, Archive]
    unsupported: list[str]
    skipped: list[str]
    keys: dict[str, dict[str, int]]


@pytest.fixture
def source_files() -> dict[str, dict[str, str]]:
    one = '"00000001";"First";"2062";"49";"10,00";"01";""\n'
    other = '"00000002";"Second";"2062";"49";"-1,00";"01";""\n'
    return {
        "Other.zip": {"notes.txt": "Other release"},
        "Empresas0.zip": {"0.EMPRECSV.csv": one + other},
        "Empresas1.zip": {"1.EMPRECSV.csv": one.replace("First", "Edited") + other},
        "Simples.zip": {"SIMPLESCSV.csv": '"00000001";"S";"20240201";"20241231";"N";"0";""\n'},
    }


@pytest.mark.parametrize("output,workers", [("postgres", 1), ("postgres", 2), ("parquet", 1), ("parquet", 2)])
def test_monthly_evidence(
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    empty_db: Database,
    monkeypatch: pytest.MonkeyPatch,
    output: OutputFormat,
    workers: int,
) -> None:
    url, _, _ = source_server
    path = tmp_path / "quality.json"
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        process_workers=workers,
        temp_dir=str(tmp_path / "downloads"),
        output_format=output,
        parquet_output_dir=str(tmp_path / "out"),
        parquet_typed_output=True,
        retry_attempts=1,
    )
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--monthly-report", str(path)])
    main(cfg)
    observed = msgspec.json.decode(path.read_bytes(), type=Report)
    assert observed["version"] == 1 and observed["month"] == "2024-01"
    assert observed["status"] == "loaded" and observed["as_of"] == "2024-01-31"
    assert observed["unsupported"] == ["Other.zip"]
    assert observed["skipped"] == []
    assert observed["keys"]["empresas"] == {"distinct_keys": 2, "duplicate_rows": 2, "conflicting_keys": 1}
    assert len(observed["archives"]) == 3
    assert all(len(item["sha256"]) == 64 for item in observed["archives"].values())
    assert observed["archives"]["Empresas0.zip"]["members"]["0.EMPRECSV.csv"] == {
        "rows": 2,
        "changes": {"capital_social.normalized": 1, "capital_social.negative": 1},
    }
    assert observed["archives"]["Simples.zip"]["members"]["SIMPLESCSV.csv"]["changes"] == {
        "data_opcao_pelo_simples.out_of_range": 1,
        "data_opcao_pelo_mei.placeholder": 1,
    }
    assert b"First" not in path.read_bytes()
    if output == "postgres":
        with empty_db.connect().cursor() as cur:
            cur.execute("SELECT count(*) FROM empresas")
            assert cur.fetchone() == (2,)
            cur.execute("SELECT data_opcao_pelo_simples,data_exclusao_do_simples FROM dados_simples")
            assert cur.fetchone() == (None, date(2024, 12, 31))
    else:
        assert pl.read_parquet(tmp_path / "out/empresas.parquet").height == 4
        assert pl.read_parquet(tmp_path / "out/dados_simples.parquet").select(
            "data_opcao_pelo_simples", "data_exclusao_do_simples"
        ).row(0) == (None, date(2024, 12, 31))

    main(cfg)
    skipped = msgspec.json.decode(path.read_bytes(), type=Report)
    assert skipped["status"] == "unchanged"
    assert skipped["skipped"] == sorted(observed["archives"])
    assert skipped["archives"] == {} and skipped["keys"] == {}


def test_report_covers_only_replayed_files(
    source_server: tuple[str, Event, list[str]], tmp_path: Path, empty_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, fault, _ = source_server
    path = tmp_path / "evidence.json"
    path.write_text("stale")
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01", "--monthly-report", str(path)])
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        retry_attempts=1,
        download_workers=1,
    )
    fault.set()
    with pytest.raises(SystemExit):
        main(cfg)
    assert not path.exists()
    fault.clear()
    main(cfg)
    observed = msgspec.json.decode(path.read_bytes(), type=Report)
    assert observed["skipped"] == ["Empresas0.zip"]
    assert observed["keys"]["empresas"]["duplicate_rows"] == 0


@pytest.mark.parametrize("flag", ["--list", "--ecf"])
def test_monthly_report_requires_monthly_ingestion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str) -> None:
    path = tmp_path / "quality.json"
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", flag, "--monthly-report", str(path)])
    with pytest.raises(SystemExit) as error:
        main(Config(database_url="", output_format="parquet"))
    assert error.value.code == 1
    assert not path.exists()


def test_duplicate_archive_listing_fails_before_loading(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "quality.json"
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--monthly-report", str(path)])
    monkeypatch.setattr("main.Downloader.get_latest_directory", Mock(return_value="2024-01"))
    monkeypatch.setattr("main.Downloader.get_directory_files", Mock(return_value=["Empresas0.zip"] * 2))
    with pytest.raises(SystemExit) as error:
        main(Config(database_url="", output_format="parquet", temp_dir=str(tmp_path)))
    assert error.value.code == 1
    assert not path.exists()


@pytest.mark.parametrize("name", ["manifest.json", "manifest-ecf.json", "empresas.parquet"])
def test_report_does_not_clobber_parquet_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    path = tmp_path / name
    path.write_text("previous")
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--monthly-report", str(path)])
    with pytest.raises(SystemExit) as error:
        main(Config(database_url="", output_format="parquet", parquet_output_dir=str(tmp_path)))
    assert error.value.code == 1
    assert path.read_text() == "previous"


@pytest.mark.parametrize("source_files", [{"Cnaes.zip": {"CNAECSV.csv": '"0111301";"Cultivo de café"\n'}}])
def test_complete_month_reports_unchanged_without_downloading(
    source_server: tuple[str, Event, list[str]], tmp_path: Path, empty_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, _, downloads = source_server
    path = tmp_path / "report.json"
    cfg = Config(database_url=empty_db.database_url, base_url=url, share_token="test", temp_dir=str(tmp_path))
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--monthly-report", str(path)])
    main(cfg)
    assert downloads == ["/2024-01/Cnaes.zip"]
    downloads.clear()
    main(cfg)
    report = msgspec.json.decode(path.read_bytes(), type=Report)
    assert downloads == []
    assert report["status"] == "unchanged"
    assert report["skipped"] == ["Cnaes.zip"]
    assert report["unsupported"] == []
    assert report["archives"] == {} and report["keys"] == {}
