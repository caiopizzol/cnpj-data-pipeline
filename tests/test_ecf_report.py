"""Exercise the PostgreSQL ECF report through the CLI and real ZIP extraction."""

import hashlib
import json
import zipfile
from collections import Counter
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import pytest

from config import Config, OutputFormat
from downloader import RemoteFile
from main import ecf_tracking_directory, main
from processor import process_file

NAME = "entidades-imunes-e-isentas.zip"
ENTRY = RemoteFile(NAME, etag='"v1"')
STANDARD = "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n2024,00000001000100,0,ISENTO,3\n"
DETAILED = (
    "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|cod_tipo_entidade|tipo_entidade|"
    "sit_especial|cnae|cod_nat|f0000_ano\n"
    "00000002000100||0|||IMUNE||||||2023\n"
    "00000002000100||0|||IMUNE||||||2023\n"
    "00000002000100||0|||IMUNE||||||2024\n"
)


def download(url: str, directory: str, filename: str, path: Path, log: object) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("data/imunes-e-isentas-2020.csv", DETAILED)
        archive.writestr("Imunes e Isentas.csv", STANDARD)
        archive.writestr("Imunes e Isentas.txt", "Notes")


@pytest.fixture
def report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    path = tmp_path / "ecf.json"
    path.write_text('{"status":"loaded"}')
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--ecf", "--ecf-report", str(path)])
    monkeypatch.setattr("main.ECF_ZIP_PREFIXES", ("ENTIDADES-IMUNES-E-ISENTAS",))
    with (
        patch("main.Downloader.get_directory_file_metadata", return_value=[ENTRY]),
        patch("main.Downloader._download_zip", side_effect=download),
        patch("database.Database.ensure_schema"),
        patch("database.Database.get_processed_files", return_value=set()),
        patch("database.Database.stage_ecf_batch"),
    ):
        yield path


@pytest.mark.parametrize(
    ("flags", "output"),
    [([], "postgres"), (["--ecf", "--list"], "postgres"), (["--ecf"], "parquet")],
)
def test_report_requires_postgres_ecf_load(
    flags: list[str], output: OutputFormat, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "ecf.json"
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", *flags, "--ecf-report", str(path)])
    with patch("main.Downloader") as downloader, pytest.raises(SystemExit) as error:
        main(Config(database_url="postgres", output_format=output, temp_dir=str(tmp_path)))
    assert error.value.code == 1
    downloader.assert_not_called()
    assert not path.exists()


def test_report_cannot_replace_the_active_run_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lock = tmp_path / ".pipeline.lock"
    lock.write_text("existing lock")
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--ecf", "--ecf-report", str(lock)])
    with patch("main.Downloader") as downloader, patch("database.Database"), pytest.raises(SystemExit) as error:
        main(Config(database_url="postgres", temp_dir=str(tmp_path)))
    assert error.value.code == 1
    downloader.assert_not_called()
    assert lock.read_text() == "existing lock"


@pytest.mark.parametrize("fail_commit", [True, False])
def test_report_waits_for_commit_and_counts_each_zip_member(report: Path, fail_commit: bool) -> None:
    attempted = False

    @contextmanager
    def snapshot(*args: object, **kwargs: object) -> Generator[dict[str, int]]:
        nonlocal attempted
        assert kwargs["report"] is True
        totals: dict[str, int] = {}
        yield totals
        assert not report.exists()
        attempted = True
        if fail_commit:
            raise RuntimeError("commit failed")
        totals.update(rows=3, filings=6)

    tmp = report.parent / "cache"
    cfg = Config(database_url="postgres", temp_dir=str(tmp), keep_files=True, batch_size=1)
    with patch("database.Database.ecf_snapshot", snapshot):
        if fail_commit:
            with pytest.raises(SystemExit) as error:
                main(cfg)
            assert error.value.code == 1
            assert attempted
            assert list(report.parent.iterdir()) == [tmp]
        else:
            main(cfg)
            assert attempted
            digest = hashlib.sha256((tmp / f"root.{NAME}").read_bytes()).hexdigest()
            members = {
                "imunes-e-isentas-2020.csv": {"years": {"2023": 2, "2024": 1}, "staged_rows": 2},
                "Imunes e Isentas.csv": {"years": {"2024": 1}, "staged_rows": 1},
            }
            assert json.loads(report.read_text()) == {
                "version": 1,
                "release": ecf_tracking_directory([ENTRY]),
                "status": "loaded",
                "archives": {NAME: {"sha256": digest, "members": members}},
                "rows": 3,
                "filings": 6,
            }


@pytest.mark.parametrize("duplicate", ["listing", "member"])
def test_ambiguous_evidence_removes_stale_report(
    report: Path, duplicate: str, caplog: pytest.LogCaptureFixture
) -> None:
    other = ENTRY if duplicate == "listing" else RemoteFile("entidades-imunes-e-isentas-2.zip")
    with (
        patch("main.Downloader.get_directory_file_metadata", return_value=[ENTRY, other]),
        patch("database.Database.ecf_snapshot"),
        pytest.raises(SystemExit) as error,
    ):
        main(Config(database_url="postgres", temp_dir=str(report.parent / "cache")))
    assert error.value.code == 1
    assert ("Duplicate archive" if duplicate == "listing" else "Duplicate ECF CSV") in caplog.text
    assert not report.exists()


@pytest.mark.parametrize("value", ["0024", "24", "", "２０２４"])
def test_bad_year_cannot_become_a_report_key(tmp_path: Path, value: str) -> None:
    member = tmp_path / "Imunes e Isentas.csv"
    member.write_text(STANDARD.replace("2024", value))
    with pytest.raises(ValueError, match="Invalid ECF year"):
        list(process_file(member, ecf_years=Counter()))


def test_failed_atomic_publish_removes_temporary_file(report: Path) -> None:
    with (
        patch("database.Database.get_processed_files", return_value={NAME}),
        patch.object(Path, "replace", side_effect=PermissionError("write denied")),
        pytest.raises(PermissionError),
    ):
        main(Config(database_url="postgres", temp_dir=str(report.parent / "cache")))
    assert list(report.parent.iterdir()) == [report.parent / "cache"]
